// k6 smoke test: fraud rules.   k6 run k6/smoke_fraud.js
// Needs producer + consumer (+ Kafka, Redis, Postgres) running.
//
// Fires one request per reachable fraud rule through the public API, then checks the consumer's
// `fraud_detected_total{reason=...}` counters went up by the expected amount.
// INVALID_AMOUNT (<= 0) is not testable here: the producer rejects it with 400 before Kafka.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

const PRODUCER = __ENV.PRODUCER_URL || 'http://localhost:4000';
const CONSUMER = __ENV.CONSUMER_URL || 'http://localhost:3100';
const RATE_LIMIT = Number(__ENV.FRAUD_RATE_LIMIT || 5); // must match the consumer's FRAUD_RATE_LIMIT
const MAX_AMOUNT = Number(__ENV.FRAUD_MAX_AMOUNT || 10000); // must match FRAUD_MAX_AMOUNT
const TIMEOUT_S = Number(__ENV.E2E_TIMEOUT_S || 30);
const JSON_HEADERS = { headers: { 'Content-Type': 'application/json' } };

export const options = {
  vus: 1,
  iterations: 1,
  thresholds: { checks: ['rate==1'], http_req_failed: ['rate==0'] },
};

function fraudCounts() {
  const body = http.get(`${CONSUMER}/metrics`).body || '';
  const out = {};
  for (const line of body.split('\n')) {
    const m = line.match(/^fraud_detected_total\{.*reason="([A-Z_]+)".*\}\s+([0-9.e+]+)/);
    if (m) out[m[1]] = (out[m[1]] || 0) + Number(m[2]);
  }
  return out;
}

function submit(payload) {
  const r = http.post(`${PRODUCER}/transactions`, JSON.stringify(payload), JSON_HEADERS);
  check(r, { 'accepted (202)': (x) => x.status === 202 });
}

export default function () {
  const before = fraudCounts();
  const delta = (now, reason) => (now[reason] || 0) - (before[reason] || 0);

  // 1. self transfer
  const self = uuidv4();
  submit({ userId: self, receiverId: self, amount: 10 });

  // 2. amount above the limit
  submit({ userId: uuidv4(), receiverId: uuidv4(), amount: MAX_AMOUNT + 0.01 });

  // 3. rate limit: one user sends RATE_LIMIT + 2 requests inside the window
  const spammer = uuidv4();
  for (let i = 0; i < RATE_LIMIT + 2; i++) {
    submit({ userId: spammer, receiverId: uuidv4(), amount: 1 });
  }

  const expected = { SELF_TRANSFER: 1, AMOUNT_LIMIT_EXCEEDED: 1, RATE_LIMIT_EXCEEDED: 2 };

  let now = before;
  const deadline = Date.now() + TIMEOUT_S * 1000;
  while (Date.now() < deadline) {
    now = fraudCounts();
    if (Object.entries(expected).every(([r, n]) => delta(now, r) >= n)) break;
    sleep(1);
  }

  for (const [reason, n] of Object.entries(expected)) {
    check(null, {
      [`${reason}: consumer flagged >= ${n} (got ${delta(now, reason)})`]: () => delta(now, reason) >= n,
    });
  }
}
