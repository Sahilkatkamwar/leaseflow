import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = __ENV.API_URL || 'http://localhost:3001';

const jobsCreated = new Counter('leaseflow_jobs_created');
const jobsDeduplicated = new Counter('leaseflow_jobs_deduplicated');
const submitLatencyMs = new Trend('leaseflow_submit_latency_ms');

export const options = {
  scenarios: {
    concurrent_ingestion: {
      executor: 'ramping-arrival-rate',
      startRate: 20,
      timeUnit: '1s',
      preAllocatedVUs: 25,
      maxVUs: 80,
      stages: [
        { target: 80, duration: '10s' },
        { target: 150, duration: '20s' },
        { target: 40, duration: '10s' },
      ],
    },
    idempotency_contention: {
      executor: 'constant-vus',
      vus: 10,
      duration: '15s',
      exec: 'idempotentContention',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<150'],
  },
};

export default function () {
  const payload = JSON.stringify({
    queue: __ITER % 2 === 0 ? 'payments' : 'emails',
    type: __ITER % 2 === 0 ? 'payment.capture' : 'email.send',
    priority: __ITER % 5 === 0 ? 5 : 0,
    payload: {
      delayMs: 25,
      vu: __VU,
      iter: __ITER,
    },
  });

  const res = http.post(`${BASE_URL}/api/jobs`, payload, {
    headers: { 'Content-Type': 'application/json' },
  });

  submitLatencyMs.add(res.timings.duration);
  const ok = check(res, {
    'enqueue returns 201': (r) => r.status === 201,
  });
  if (ok) {
    jobsCreated.add(1);
  }
}

export function idempotentContention() {
  const bucket = Math.floor(Date.now() / 2000);
  const key = `k6-idem-${bucket}`;
  const res = http.post(
    `${BASE_URL}/api/jobs`,
    JSON.stringify({
      queue: 'payments',
      type: 'payment.capture',
      idempotencyKey: key,
      payload: { delayMs: 15, bucket },
    }),
    { headers: { 'Content-Type': 'application/json' } },
  );

  check(res, {
    'idempotent post returns 200 or 201': (r) =>
      r.status === 200 || r.status === 201,
  });

  if (res.status === 201) {
    jobsCreated.add(1);
  } else if (res.status === 200) {
    jobsDeduplicated.add(1);
  }
  sleep(0.05);
}
