import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';
import { Counter } from 'k6/metrics';
const won = new Counter('seckill_won');
const rejected = new Counter('seckill_rejected');
// 结果未知（Redis 超时等）返回 success:true + status:PENDING，不能算抢到，单独计数
const pending = new Counter('seckill_pending');
export const options = {
  scenarios: { s: { executor: 'shared-iterations', vus: Number(__ENV.VUS), iterations: Number(__ENV.N), maxDuration: '180s' } },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};
export default function () {
  const i = exec.scenario.iterationInTest + 1 + Number(__ENV.OFFSET || 0);
  const r = http.post(`http://app:8081/voucher-order/seckill/${__ENV.VID}`, null, { headers: { authorization: `lt-u${i}` } });
  check(r, { http200: (x) => x.status === 200 });
  if (r.status === 200 && r.body.indexOf('"status":"SUCCESS"') >= 0) won.add(1);
  else if (r.status === 200 && r.body.indexOf('"status":"PENDING"') >= 0) pending.add(1);
  else rejected.add(1);
}
