// k6 smoke test: is the whole pipeline alive and wired end to end?
//
//   k6 run k6/smoke.js
//   k6 run -e PRODUCER_URL=http://localhost:4000 -e CONSUMER_URL=http://localhost:3100 k6/smoke.js
//
// Needs producer, consumer, Kafka, Postgres and Redis running.
// Users are random UUIDs, so the consumer replies `transaction.failed` (SENDER_NOT_FOUND):
// that still proves producer -> Kafka -> consumer -> Kafka works.
import http from 'k6/http';
import { check, group, sleep } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

const PRODUCER = __ENV.PRODUCER_URL || 'http://localhost:4000';
const CONSUMER = __ENV.CONSUMER_URL || 'http://localhost:3100';
const E2E_TIMEOUT_S = Number(__ENV.E2E_TIMEOUT_S || 30);
const JSON_HEADERS = { headers: { 'Content-Type': 'application/json' } };

export const options = {
  scenarios: {
    smoke: { executor: 'shared-iterations', vus: 1, iterations: 5, maxDuration: '1m' },
  },
  thresholds: {
    checks: ['rate==1'],
    'http_req_failed{expected:no}': ['rate<0.01'],
    'http_req_duration{endpoint:create}': ['p(95)<500'],
    'http_req_duration{endpoint:health}': ['p(95)<200'],
  },
};

// Sum every series of a counter in Prometheus text format.
function counterSum(body, name) {
  let total = 0;
  for (const line of body.split('\n')) {
    if (line.startsWith(name + '{') || line.startsWith(name + ' ')) {
      total += Number(line.slice(line.lastIndexOf(' ') + 1)) || 0;
    }
  }
  return total;
}

function snapshot() {
  const p = http.get(`${PRODUCER}/metrics`, { tags: { endpoint: 'metrics' } });
  const c = http.get(`${CONSUMER}/metrics`, { tags: { endpoint: 'metrics' } });
  return {
    accepted: counterSum(p.body || '', 'transactions_requested_total'),
    processed: counterSum(c.body || '', 'transactions_processed_total'),
  };
}

export function setup() {
  const p = http.get(`${PRODUCER}/health/ready`);
  const c = http.get(`${CONSUMER}/health/ready`);
  if (p.status !== 200 || c.status !== 200) {
    throw new Error(`Services not ready (producer ${p.status}, consumer ${c.status}): ${p.body} ${c.body}`);
  }
  return snapshot();
}

export default function () {
  group('health', () => {
    for (const [name, base] of [['producer', PRODUCER], ['consumer', CONSUMER]]) {
      const live = http.get(`${base}/health`, { tags: { endpoint: 'health' } });
      check(live, { [`${name} /health 200`]: (r) => r.status === 200 });

      const ready = http.get(`${base}/health/ready`, { tags: { endpoint: 'health' } });
      check(ready, {
        [`${name} /health/ready 200`]: (r) => r.status === 200,
        [`${name} dependencies up`]: (r) =>
          Object.values(r.json('dependencies')).every((d) => d.status === 'up'),
      });

      const m = http.get(`${base}/metrics`, { tags: { endpoint: 'metrics' } });
      check(m, {
        [`${name} /metrics is Prometheus text`]: (r) =>
          r.status === 200 &&
          r.headers['Content-Type'].includes('text/plain') &&
          r.body.includes('dependency_up'),
      });
    }
  });

  group('submit transaction', () => {
    const body = JSON.stringify({ userId: uuidv4(), receiverId: uuidv4(), amount: 10.5 });
    const res = http.post(`${PRODUCER}/transactions`, body, {
      ...JSON_HEADERS,
      tags: { endpoint: 'create' },
    });
    check(res, {
      'POST /transactions 202': (r) => r.status === 202,
      'status is pending': (r) => r.json('status') === 'pending',
      'ids returned': (r) => !!r.json('transactionId') && !!r.json('eventId'),
    });
  });

  group('input validation', () => {
    const params = {
      ...JSON_HEADERS,
      tags: { endpoint: 'create', expected: 'no' },
      responseCallback: http.expectedStatuses(400),
    };
    const cases = {
      'non-uuid userId': { userId: 'nope', receiverId: uuidv4(), amount: 1 },
      'negative amount': { userId: uuidv4(), receiverId: uuidv4(), amount: -5 },
      'too many decimals': { userId: uuidv4(), receiverId: uuidv4(), amount: 1.234 },
      'missing fields': {},
    };
    for (const [name, payload] of Object.entries(cases)) {
      const r = http.post(`${PRODUCER}/transactions`, JSON.stringify(payload), params);
      check(r, { [`400 for ${name}`]: (x) => x.status === 400 });
    }
  });

  sleep(0.5);
}

// End-to-end assertion: everything the producer accepted must be processed by the consumer.
export function teardown(before) {
  const deadline = Date.now() + E2E_TIMEOUT_S * 1000;
  let accepted = 0;
  let processed = 0;
  while (Date.now() < deadline) {
    const now = snapshot();
    accepted = now.accepted - before.accepted;
    processed = now.processed - before.processed;
    if (processed >= accepted) break;
    sleep(1);
  }
  const ok = check(null, {
    [`consumer processed all ${accepted} accepted transactions (got ${processed})`]: () =>
      accepted > 0 && processed >= accepted,
  });
  if (!ok) {
    throw new Error(
      `End-to-end failed: producer accepted ${accepted}, consumer processed ${processed} within ${E2E_TIMEOUT_S}s`,
    );
  }
}
