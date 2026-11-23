# Financial Transaction Pipeline

Producer (HTTP → Kafka) and consumer (Kafka → Postgres/Redis) NestJS services with fraud rules, idempotency, retries, a DLQ and full Prometheus/Grafana monitoring.

```
Client → POST /transactions → producer ─ transaction.requested ─► consumer ─► Postgres (transfer)
                                 ▲                                   │  └──► Redis (idempotency, rate limit)
                                 └── transaction.succeeded / .failed ┘
                                      DLQ.transaction ◄── poison / exhausted retries ──┘
```

## Run locally
```bash
docker compose up -d                       # kafka, postgres, redis, prometheus, grafana
cd producer && cp .env.example .env && npm i && npm run start:dev
cd consumer && cp .env.example .env && npm i && npm run start:dev
```
Seed two users (`users(id uuid, balance numeric, name)`), then:
```bash
curl -X POST localhost:4000/transactions -H 'content-type: application/json' \
  -d '{"userId":"<uuid>","receiverId":"<uuid>","amount":100.50}'      # 202 pending
```
Grafana http://localhost:3000 (dashboard "Transaction Pipeline"), Prometheus http://localhost:9090.

## Processing flow (consumer)
parse/validate → idempotency claim (Redis) → fraud rules → DB transfer (one transaction, row locks) → publish outcome.
Each stage retries (`RETRIES`, exponential backoff). Exhausted retries write **one** message to `DLQ.transaction`; the claim is released if nothing was committed. Business rejections (fraud, insufficient funds, unknown user) are published as `transaction.failed` with a `reason`.

## Monitoring
| Endpoint | Purpose |
|---|---|
| `GET /health` | liveness |
| `GET /health/ready` | Postgres/Redis/Kafka + consumers; 503 when degraded |
| `GET /metrics` | Prometheus |

Key metrics: `transactions_processed_total{outcome}`, `transactions_rejected_total{reason}`, `fraud_detected_total{reason}`, `transaction_processing_duration_seconds`, `transaction_end_to_end_seconds`, `processing_retries_total{stage}`, `dlq_published_total` / `dlq_messages_total`, `kafka_consumer_lag`, `kafka_consumer_up`, `dependency_up`, `http_request_duration_seconds`. Alert rules: `monitoring/alerts.yml`. Logs are JSON lines with `eventId` / `transactionId` (`LOG_FORMAT=pretty` for dev).

## DLQ
Envelope: `{eventId, transactionId, reason, error, attempts, source{topic,partition,offset}, payload, service, failedAt}`. `payload` is the original message verbatim: to replay, republish it to `transaction.requested` after fixing the cause. The DLQ consumer only counts and logs; it never re-processes automatically.

## Tests
`npm test` (unit) and `npm run test:integration` in each service. Consumer integration tests need Postgres + Redis (`POSTGRES_*`, `REDIS_*` env vars).
