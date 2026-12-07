// 同一用户并发请求多次：每个用户连续占 REP 个迭代，被不同 VU 同时取走
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';
// PENDING（结果未知）单独计数，不算抢到
const won = new Counter('won'), pending = new Counter('pending'), limited = new Counter('limited_429'), repeat = new Counter('repeat_rejected'), other = new Counter('other_fail');
export const options = {
  scenarios: { s: { executor: 'shared-iterations', vus: Number(__ENV.VUS), iterations: Number(__ENV.N), maxDuration: '180s' } },
  summaryTrendStats: ['avg', 'p(95)', 'p(99)'],
};
export default function () {
  const u = Math.floor(exec.scenario.iterationInTest / Number(__ENV.REP)) + 1 + Number(__ENV.OFFSET || 0);
  const r = http.post(`http://app:8081/voucher-order/seckill/${__ENV.VID}`, null, { headers: { authorization: `lt-u${u}` } });
  if (r.status === 429) limited.add(1);
  else if (r.body.indexOf('"status":"SUCCESS"') >= 0) won.add(1);
  else if (r.body.indexOf('"status":"PENDING"') >= 0) pending.add(1);
  else if (r.body.indexOf('重复') >= 0) repeat.add(1);
  else other.add(1);
}
