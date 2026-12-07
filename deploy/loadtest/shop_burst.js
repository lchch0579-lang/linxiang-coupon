// 击穿：200 个并发同时请求同一个商铺
import http from 'k6/http';
export const options = {
  scenarios: { s: { executor: 'per-vu-iterations', vus: Number(__ENV.VUS || 200), iterations: 1, maxDuration: '60s' } },
  summaryTrendStats: ['avg', 'p(95)', 'p(99)'],
};
const path = __ENV.MODE === 'baseline' ? '/shop/benchmark/redis/' : '/shop/';
export default function () {
  const r = http.get(`http://app:8081${path}${__ENV.ID}`, { headers: { authorization: 'lt-admin' } });
  if (r.status !== 200 || r.body.indexOf('"success":true') < 0) console.error('bad ' + r.status);
}
