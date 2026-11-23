import http from 'k6/http';
import { check, sleep } from 'k6';

const PRODUCER = __ENV.PRODUCER_URL || 'http://localhost:4000';
const CONSUMER = __ENV.CONSUMER_URL || 'http://localhost:3100';
const SENDER = __ENV.SENDER_ID || '11111111-1111-4111-8111-111111111111';
const RECEIVER = __ENV.RECEIVER_ID || '22222222-2222-4222-8222-222222222222';
const TIMEOUT_S = Number(__ENV.E2E_TIMEOUT_S || 30);

export const options = {
  vus: 1,
  iterations: 1,
  thresholds: { checks: ['rate==1'], http_req_failed: ['rate==0'] },
};

function outcome(label) {
  const body = http.get(`${CONSUMER}/metrics`).body || '';
  let total = 0;
  for (const line of body.split('\n')) {
    if (line.startsWith('transactions_processed_total{') && line.includes(`outcome="${label}"`)) {
      total += Number(line.slice(line.lastIndexOf(' ') + 1)) || 0;
    }
  }
  return total;
}

export function setup() {
  return { succeeded: outcome('succeeded'), rejected: outcome('rejected') };
}

export default function (before) {
  const res = http.post(
    `${PRODUCER}/transactions`,
    JSON.stringify({ userId: SENDER, receiverId: RECEIVER, amount: 10 }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(res, {
    'POST /transactions 202': (r) => r.status === 202,
    'status is pending': (r) => r.json('status') === 'pending',
  });

  let succeeded = 0;
  const deadline = Date.now() + TIMEOUT_S * 1000;
  while (Date.now() < deadline) {
    succeeded = outcome('succeeded') - before.succeeded;
    if (succeeded >= 1) break;
    sleep(1);
  }

  check(null, {
    'transfer succeeded (consumer outcome=succeeded)': () => succeeded >= 1,
    'not rejected': () => outcome('rejected') - before.rejected === 0,
  });
}
