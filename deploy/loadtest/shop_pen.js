// 缓存穿透：请求不存在的商铺 ID。IDS=random 每次随机新 ID；IDS=fixed 在 100 个固定的不存在 ID 里轮换
import http from 'k6/http';
import exec from 'k6/execution';
export const options = {
  scenarios: { s: { executor: 'shared-iterations', vus: Number(__ENV.VUS), iterations: Number(__ENV.N), maxDuration: '180s' } },
  summaryTrendStats: ['avg', 'p(95)', 'p(99)'],
};
const path = __ENV.MODE === 'baseline' ? '/shop/benchmark/redis/' : '/shop/';
export default function () {
  const i = exec.scenario.iterationInTest;
  const id = __ENV.IDS === 'fixed' ? 5000000 + (i % 100) : 1000000000 + Math.floor(Math.random() * 1e9);
  http.get(`http://app:8081${path}${id}`, { headers: { authorization: 'lt-admin' } });
}
