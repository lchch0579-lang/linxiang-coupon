#!/bin/bash
# token 续期 A/B：bash run_token_ab.sh old|new
#   old = 每个请求 HGETALL + EXPIRE；new = HGETALL，剩余有效期不足一半才 EVALSHA 续期。
# 同一台机器、全新环境：预热 1 轮 + 正式 2 轮，每轮 200 VU、2 万次带 token 的 GET /shop/1。
# 正式轮前 CONFIG RESETSTAT，轮后读 INFO commandstats，算每请求 Redis 命令数。
# 工作目录 L 里需要 app_old.jar / app_new.jar、compose.yml、Dockerfile、shop_token.js。
set -u
PHASE=$1; L=${L:-$(pwd)}; cd "$L"
export MSYS_NO_PATHCONV=1
P=linxiang-loadtest; POOL=2000; R="docker exec -i $P-redis-1 redis-cli"
cp app_$PHASE.jar app.jar
docker compose -f compose.yml down -v >/dev/null 2>&1
docker compose -f compose.yml build app >/dev/null 2>&1
docker compose -f compose.yml up -d >/dev/null 2>&1
for i in $(seq 1 90); do s=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8091/shop/1); [ "$s" = "200" ] && break; sleep 3; done
echo "[$PHASE] app ready (http $s)"
# 种 token，TTL 都是 30 分钟（和线上一致）。new 格式多一个 tokenExpireAt 字段（毫秒，Redis 时钟）
now_ms=$($R TIME | head -1)000
exp_ms=$((now_ms + 1800000))
for i in $(seq 1 $POOL); do
  if [ "$PHASE" = "old" ]; then
    echo "HSET login:token:lt-u$i id $((100000 + i)) nickName u$i icon x"
  else
    echo "HSET login:token:lt-u$i id $((100000 + i)) nickName u$i icon x tokenExpireAt $exp_ms"
  fi
  echo "PEXPIRE login:token:lt-u$i 1800000"
done > seed_$PHASE.txt
$R < seed_$PHASE.txt > /dev/null
echo "[$PHASE] seeded $($R DBSIZE) keys"
k6() { docker run --rm --network ${P}_default -v $L:/scripts grafana/k6:0.52.0 run --quiet -e VUS=200 -e N=20000 -e POOL=$POOL -e SHOP=1 --summary-export /scripts/$1 /scripts/shop_token.js > /dev/null 2>&1; }
k6 out_${PHASE}_warmup.json
sleep 5
for r in 1 2; do
  $R CONFIG RESETSTAT > /dev/null
  k6 out_${PHASE}_run$r.json
  $R INFO commandstats > cmdstats_${PHASE}_run$r.txt
  python -I - "$PHASE run$r" out_${PHASE}_run$r.json cmdstats_${PHASE}_run$r.txt <<'PY'
import json, re, sys
label, k6, stats = sys.argv[1:4]
m = json.load(open(k6))["metrics"]
n = m["http_reqs"]["count"]
calls = {}
for line in open(stats, encoding="utf-8", errors="replace"):
    g = re.match(r"cmdstat_([^:]+):calls=(\d+)", line.strip())
    if g and g.group(1) not in ("info", "config|resetstat", "config"):
        calls[g.group(1)] = int(g.group(2))
total = sum(calls.values())
print(json.dumps(dict(label=label, requests=n, qps=round(m["http_reqs"]["rate"]),
    p50=round(m["http_req_duration"]["p(50)"], 1), p99=round(m["http_req_duration"]["p(99)"], 1),
    ok_rate=round(m["checks"]["value"], 4), redis_cmds_per_req=round(total / n, 3),
    per_req={k: round(v / n, 3) for k, v in sorted(calls.items()) if v / n >= 0.001}), ensure_ascii=False))
PY
  sleep 5
done
echo "[$PHASE] run2 expire/evalsha calls: $(grep -oE 'cmdstat_(p?expire|evalsha):calls=[0-9]+' cmdstats_${PHASE}_run2.txt | xargs)"
# 收尾：KEEP=1 时保留环境（便于继续验证），否则拆掉
[ "${KEEP:-0}" = "1" ] || docker compose -f compose.yml down -v >/dev/null 2>&1
