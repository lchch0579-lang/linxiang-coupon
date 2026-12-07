#!/bin/bash
# A: 缓存穿透 / 击穿；B: 同一用户并发多次秒杀。环境已由外部启动（linxiang-loadtest）。
set -u
L=${L:-$(pwd)}; cd "$L"; export MSYS_NO_PATHCONV=1
P=linxiang-loadtest; R="docker exec $P-redis-1 redis-cli"
sel() { docker exec $P-mysql-1 mysql -uroot -proot-loadtest -N -e "show global status like 'Com_select'" 2>/dev/null | awk '{print $2}'; }
k6() { docker run --rm --network ${P}_default -v $L:/scripts grafana/k6:0.52.0 run --quiet "$@" > /dev/null 2>&1; }
summ() { python -I -c "import json,sys; m=json.load(open(sys.argv[1]))['metrics']; d=m['http_req_duration']; print('qps=%d p99=%.1fms' % (m['http_reqs']['rate'], d['p(99)']), end='')" "$1"; }

echo "== 噪声：空闲 10 秒的 MySQL SELECT 增量"
a=$(sel); sleep 10; b=$(sel); echo "idle_10s=$((b-a))"

echo "== A1 穿透：2 万次请求，每次一个随机的不存在 ID（100 并发）"
for MODE in main baseline; do
  a=$(sel); k6 -e MODE=$MODE -e IDS=random -e N=20000 -e VUS=100 --summary-export /scripts/pen_random_$MODE.json /scripts/shop_pen.js; sleep 2; b=$(sel)
  echo -n "$MODE random: mysql_selects=$((b-a)) "; summ pen_random_$MODE.json; echo
done
echo "== A2 穿透：2 万次请求，在 100 个固定的不存在 ID 里轮换"
for MODE in main baseline; do
  a=$(sel); k6 -e MODE=$MODE -e IDS=fixed -e N=20000 -e VUS=100 --summary-export /scripts/pen_fixed_$MODE.json /scripts/shop_pen.js; sleep 2; b=$(sel)
  echo -n "$MODE fixed100: mysql_selects=$((b-a)) "; summ pen_fixed_$MODE.json; echo
done

echo "== A3 击穿（key 不存在，走互斥锁）：200 并发同时查同一商铺"
for id in 1 2 3 4 5; do
  $R del cache:shop:$id lock:shop:$id > /dev/null
  a=$(sel); k6 -e MODE=main -e ID=$id -e VUS=200 /scripts/shop_burst.js; sleep 1; b=$(sel)
  echo "mutex shop=$id mysql_selects=$((b-a))"
done
echo "== A4 击穿对照（基线路径：只有空值缓存，没有互斥锁）"
for id in 11 12 13 11 12; do
  $R del cache:shop:baseline:$id > /dev/null
  a=$(sel); k6 -e MODE=baseline -e ID=$id -e VUS=200 /scripts/shop_burst.js; sleep 1; b=$(sel)
  echo "baseline shop=$id mysql_selects=$((b-a))"
done
echo "== A5 逻辑过期：Redis 里是已过期的旧值，200 并发同时查"
for id in 6 7 8 9 10; do
  curl -s -H 'authorization: lt-admin' http://127.0.0.1:8091/shop/benchmark/redis/$id > /dev/null
  data=$($R get cache:shop:baseline:$id)
  past=$(( $(date +%s) * 1000 - 60000 ))
  $R set cache:shop:$id "{\"data\":$data,\"expireTime\":$past}" > /dev/null
  $R del lock:shop:$id > /dev/null
  a=$(sel); k6 -e MODE=main -e ID=$id -e VUS=200 /scripts/shop_burst.js; sleep 2; b=$(sel)
  newexp=$($R get cache:shop:$id | python -I -c "import sys,json; print(json.loads(sys.stdin.read())['expireTime'])")
  echo "logical shop=$id mysql_selects=$((b-a)) rebuilt=$([ $newexp -gt $past ] && echo yes || echo no)"
done

echo "== B 同一用户并发多次：1000 个用户每人连发 10 次，库存 1000"
b0=$(date -d '-1 minute' '+%Y-%m-%dT%H:%M:%S'); e0=$(date -d '+1 day' '+%Y-%m-%dT%H:%M:%S')
V=$(curl -s -X POST http://127.0.0.1:8091/voucher/seckill -H 'authorization: lt-admin' -H 'Content-Type: application/json' \
  -d "{\"shopId\":1,\"title\":\"rep\",\"payValue\":100,\"actualValue\":1000,\"type\":1,\"status\":1,\"stock\":1000,\"beginTime\":\"$b0\",\"endTime\":\"$e0\"}" \
  | python -I -c "import sys,json; print(json.load(sys.stdin)['data'])")
sleep 2
k6 -e VID=$V -e REP=10 -e N=10000 -e VUS=200 -e OFFSET=50000 --summary-export /scripts/repeat.json /scripts/seckill_repeat.js
for i in $(seq 1 30); do c=$(docker exec $P-mysql-1 mysql -uroot -proot-loadtest -N -e "select count(*) from linxiang_coupon.tb_voucher_order where voucher_id=$V" 2>/dev/null); n2=$c; sleep 2; c2=$(docker exec $P-mysql-1 mysql -uroot -proot-loadtest -N -e "select count(*) from linxiang_coupon.tb_voucher_order where voucher_id=$V" 2>/dev/null); [ "$c" = "$c2" ] && [ "$c" != "0" ] && break; done
python -I -c "
import json; m=json.load(open('repeat.json'))['metrics']
g=lambda k: m.get(k,{}).get('count',0)
print('requests=%d won=%d pending=%d limited_429=%d repeat_rejected=%d other_fail=%d qps=%d p99=%.1fms' % (m['http_reqs']['count'], g('won'), g('pending'), g('limited_429'), g('repeat_rejected'), g('other_fail'), m['http_reqs']['rate'], m['http_req_duration']['p(99)']))"
docker exec $P-mysql-1 mysql -uroot -proot-loadtest -N -e "select count(*) orders, count(distinct user_id) users, (select max(c) from (select count(*) c from linxiang_coupon.tb_voucher_order where voucher_id=$V group by user_id) t) max_per_user, (select stock from linxiang_coupon.tb_seckill_voucher where voucher_id=$V) db_stock from linxiang_coupon.tb_voucher_order where voucher_id=$V" 2>/dev/null | awk '{print "db: orders="$1" users="$2" max_orders_per_user="$3" db_stock="$4}'
echo "redis_stock=$($R get seckill:stock:$V)"
