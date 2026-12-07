#!/bin/bash
# 用法: bash run.sh before|after   在全新环境里：预热 1 轮 + 正式 2 轮，每轮 2 万用户抢 1000 张券
set -u
PHASE=$1; L=${L:-$(pwd)}; cd "$L"
export MSYS_NO_PATHCONV=1
P=linxiang-loadtest
cp app_$PHASE.jar app.jar
docker compose -f compose.yml down -v >/dev/null 2>&1
docker compose -f compose.yml build app >/dev/null 2>&1
docker compose -f compose.yml up -d >/dev/null 2>&1
for i in $(seq 1 90); do s=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8091/shop/1); [ "$s" = "200" ] && break; sleep 3; done
echo "[$PHASE] app ready (http $s)"
docker exec -i $P-redis-1 redis-cli < seed_users.txt > /dev/null
mk() {  # 创建一张 1000 库存的秒杀券，返回 id
  b=$(date -d '-1 minute' '+%Y-%m-%dT%H:%M:%S'); e=$(date -d '+1 day' '+%Y-%m-%dT%H:%M:%S')
  curl -s -X POST http://127.0.0.1:8091/voucher/seckill -H 'authorization: lt-admin' -H 'Content-Type: application/json' \
    -d "{\"shopId\":1,\"title\":\"lt\",\"payValue\":100,\"actualValue\":1000,\"type\":1,\"status\":1,\"stock\":1000,\"beginTime\":\"$b\",\"endTime\":\"$e\"}" \
    | python -I -c "import sys,json; print(json.load(sys.stdin)['data'])"
}
V0=$(mk); V1=$(mk); V2=$(mk); sleep 2
echo "[$PHASE] vouchers $V0 $V1 $V2"
k6() { docker run --rm --network ${P}_default -v $L:/scripts grafana/k6:0.52.0 run --quiet -e VUS=200 -e N=20000 -e VID=$1 -e OFFSET=$2 --summary-export /scripts/$3 /scripts/seckill.js > /dev/null 2>&1; }
k6 $V0 0 out_${PHASE}_warmup.json
sleep 15
for r in 1 2; do
  V=$([ $r = 1 ] && echo $V1 || echo $V2); OFF=$((r * 20000))
  n0=$(docker exec $P-app-1 sh -c 'wc -l < /tmp/gc.log')
  k6 $V $OFF out_${PHASE}_run$r.json
  docker exec $P-app-1 sh -c "tail -n +$((n0 + 1)) /tmp/gc.log" > gc_${PHASE}_run$r.log
  # 等异步建单全部落库再核对
  for i in $(seq 1 30); do c=$(docker exec $P-mysql-1 mysql -uroot -proot-loadtest -N -e "select count(*) from linxiang_coupon.tb_voucher_order where voucher_id=$V" 2>/dev/null); [ "$c" = "1000" ] && break; sleep 2; done
  chk=$(docker exec $P-mysql-1 mysql -uroot -proot-loadtest -N -e "select count(*), count(distinct user_id), (select stock from linxiang_coupon.tb_seckill_voucher where voucher_id=$V) from linxiang_coupon.tb_voucher_order where voucher_id=$V" 2>/dev/null)
  rs=$(docker exec $P-redis-1 redis-cli get seckill:stock:$V)
  python -I analyze.py out_${PHASE}_run$r.json gc_${PHASE}_run$r.log "$PHASE run$r" | tr -d '\n'
  echo "  db(orders,users,stock)=[$chk] redis_stock=$rs"
  sleep 10
done
docker exec $P-app-1 sh -c 'cat /tmp/gc.log' > gc_${PHASE}_full.log
docker exec $P-app-1 sh -c 'java -XX:+PrintFlagsFinal -version 2>/dev/null | grep -E " MaxHeapSize | UseParallelGC "' > jvm_${PHASE}.txt
