// 带登录 token 读商铺详情：每个请求都会经过 RefreshTokenInterceptor（HGETALL + 是否续期）
// 第 i 次迭代用 token lt-u{(i % POOL) + 1}，固定读 SHOP 号商铺（L1 Caffeine 命中，UV 在预热轮已全部记过）
import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';
export const options = {
  scenarios: { s: { executor: 'shared-iterations', vus: Number(__ENV.VUS), iterations: Number(__ENV.N), maxDuration: '180s' } },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};
export default function () {
  const i = exec.scenario.iterationInTest % Number(__ENV.POOL) + 1;
  const r = http.get(`http://app:8081/shop/${__ENV.SHOP || 1}`, { headers: { authorization: `lt-u${i}` } });
  check(r, { ok: (x) => x.status === 200 && x.body.indexOf('"success":true') >= 0 });
}
