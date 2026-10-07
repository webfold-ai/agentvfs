import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  vus: Number(__ENV.K6_VUS || 4),
  duration: __ENV.K6_DURATION || '15s',
  thresholds: { http_req_failed: ['rate==0'], http_req_duration: ['p(95)<1000'] },
};
const base = __ENV.AGENTVFS_URL || 'http://127.0.0.1:8770';
const token = __ENV.AGENTVFS_HTTP_TOKEN;
if (!token) throw new Error('AGENTVFS_HTTP_TOKEN is required');
const payload = JSON.stringify({ mounts: { '/fixtures': 'disk:/fixtures' }, cmdline: 'cat /fixtures/hello.txt' });

export default function () {
  const res = http.post(`${base}/execute`, payload, {
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
  });
  check(res, { 'HTTP 200': r => r.status === 200, 'fixture bytes': r => r.json('stdout') === 'agentvfs fixture\n' });
  sleep(0.1);
}
