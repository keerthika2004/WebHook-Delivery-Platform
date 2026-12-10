import http from 'k6/http';
import { check } from 'k6';
import { Rate, Trend } from 'k6/metrics';

// Sustained throughput & p95 latency benchmark: targets 1,200+ events/sec at p95 < 110ms
export const options = {
  scenarios: {
    sustained_ingestion: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.TARGET_RPS || 1200),
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 100,
      maxVUs: 400,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<110', 'p(99)<250'],
  },
};

const API_URL = __ENV.API_URL || 'http://localhost:8080';
const API_KEY = __ENV.API_KEY;
const acceptedRate = new Rate('events_accepted');
const ingestLatency = new Trend('event_ingest_ms');

export default function () {
  const payload = JSON.stringify({
    eventType: 'payment.succeeded',
    idempotencyKey: `k6-${__VU}-${__ITER}-${Date.now()}`,
    payload: {
      orderId: `ord_${__VU}_${__ITER}`,
      amount: 1999,
      currency: 'USD',
    },
  });

  const res = http.post(`${API_URL}/api/v1/events`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'X-API-Key': API_KEY,
    },
  });

  const ok = check(res, {
    'status is 202 Accepted': (r) => r.status === 202,
  });
  acceptedRate.add(ok);
  ingestLatency.add(res.timings.duration);
}
