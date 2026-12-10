import http from 'k6/http';
import { check } from 'k6';

// Flash-sale spike test to validate KEDA Kafka-lag autoscaling vs CPU-based HPA
export const options = {
  stages: [
    { duration: '30s', target: 50 },
    { duration: '1m', target: 300 },
    { duration: '2m', target: 300 },
    { duration: '30s', target: 0 },
  ],
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<150'],
  },
};

const API_URL = __ENV.API_URL || 'http://localhost:8080';
const API_KEY = __ENV.API_KEY;

export default function () {
  const payload = JSON.stringify({
    eventType: 'flash_sale.order_created',
    payload: { vu: __VU, iter: __ITER },
  });

  const res = http.post(`${API_URL}/api/v1/events`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'X-API-Key': API_KEY,
    },
  });

  check(res, { 'accepted 202': (r) => r.status === 202 });
}
