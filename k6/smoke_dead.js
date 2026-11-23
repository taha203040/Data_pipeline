import http from 'k6/http';
import { check, sleep } from 'k6';

const CONSUMER = __ENV.CONSUMER_URL || 'http://localhost:3100';
const TIMEOUT_S = Number(__ENV.E2E_TIMEOUT_S || 60);
const EXPECTED = { MALFORMED_JSON: 1, INVALID_PAYLOAD: 2 }; // matches publish-poison.ts

export const options = {
  vus: 1,
  iterations: 1,
  thresholds: { checks: ['rate==1'] },
};

function counts(name) {
  const body = http.get(`${CONSUMER}/metrics`).body || '';
  const out = {};
  for (const line of body.split('\n')) {
    if (!line.startsWith(name + '{')) continue;
    const m = line.match(/reason="([A-Z_]+)".*\}\s+([0-9.e+]+)/);
    if (m) out[m[1]] = (out[m[1]] || 0) + Number(m[2]);
  }
  return out;
}

const snapshot = () => ({
  published: counts('dlq_published_total'), // consumer wrote it to DLQ.transaction
  seen: counts('dlq_messages_total'), // DLQ consumer read it back
});
const delta = (now, old, r) => (now[r] || 0) - (old[r] || 0);

export function setup() {
  const ready = http.get(`${CONSUMER}/health/ready`);
  if (ready.status !== 200) throw new Error(`Consumer not ready (${ready.status})`);
  return snapshot();
}

export default function (before) {
  let now = before;
  const deadline = Date.now() + TIMEOUT_S * 1000;
  while (Date.now() < deadline) {
    now = snapshot();
    const done = Object.entries(EXPECTED).every(
      ([r, n]) => delta(now.published, before.published, r) >= n && delta(now.seen, before.seen, r) >= n,
    );
    if (done) break;
    sleep(1);
  }

  for (const [reason, n] of Object.entries(EXPECTED)) {
    const p = delta(now.published, before.published, reason);
    const s = delta(now.seen, before.seen, reason);
    check(null, {
      [`${reason}: written to DLQ >= ${n} (got ${p})`]: () => p >= n,
      [`${reason}: read by DLQ consumer >= ${n} (got ${s})`]: () => s >= n,
    });
  }
}
