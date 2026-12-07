import http from 'k6/http';
import { check } from 'k6';
export const options = {
  vus: Number(__ENV.VUS), duration: __ENV.DUR,
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};
export default function () {
  const id = 1 + Math.floor(Math.random() * 14);
  const r = http.get(`http://app:8081/shop/${id}`);
  check(r, { ok: (x) => x.status === 200 && x.body.indexOf('"success":true') >= 0 });
}
