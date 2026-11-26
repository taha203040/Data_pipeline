# Financial Transaction Pipeline

Producer (HTTP → Kafka) and consumer (Kafka → Postgres/Redis) NestJS services with fraud rules, idempotency, retries, a DLQ and full Prometheus/Grafana monitoring.

```
Client → POST /transactions → producer ─ transaction.requested ─► consumer ─► Postgres (transfer)
                                 ▲                                   │  └──► Redis (idempotency, rate limit)
                                 └── transaction.succeeded / .failed ┘
                                      DLQ.transaction ◄── poison / exhausted retries ──┘
```

## System overview

```mermaid
flowchart LR
  C([Client]) -->|POST /transactions| P[Producer service :4000]
  P -->|transaction.requested| K{{Kafka}}
  K -->|transaction.requested| CS[Consumer service :3100]
  CS <--> R[(Redis<br/>idempotency + rate limit)]
  CS <--> PG[(PostgreSQL<br/>users, processed_events)]
  CS -->|transaction.succeeded / failed| K
  CS -->|DLQ.transaction| K
  K -->|DLQ.transaction| CS
  K -->|succeeded / failed| P
  P -. /metrics .-> PR[Prometheus]
  CS -. /metrics .-> PR
  PR --> G[Grafana + alerts]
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

### Full happy path

```mermaid
sequenceDiagram
  autonumber
  actor C as Client
  participant P as Producer
  participant K as Kafka
  participant W as Consumer
  participant R as Redis
  participant DB as PostgreSQL
  C->>P: POST /transactions {userId, receiverId, amount}
  P->>P: validate body, generate transactionId + eventId
  P->>K: transaction.requested (key = transactionId)
  P-->>C: 202 pending
  K->>W: deliver message
  W->>W: parse + validate
  W->>R: SET idem:eventId NX
  R-->>W: claimed
  W->>R: fraud rate-limit counter
  W->>DB: BEGIN, insert processed_events, lock users, move money, COMMIT
  W->>K: transaction.succeeded (or transaction.failed + reason)
  K->>P: outcome event
  P->>P: record outcome + end-to-end latency
```

### Consumer processing flow (all outcomes)

```mermaid
flowchart TD
  A[Message received] --> B{Valid JSON object<br/>and schema?}
  B -- no --> DLQ1[[DLQ: MALFORMED_JSON / INVALID_PAYLOAD]]
  B -- yes --> C{Redis claim<br/>eventId?}
  C -- already claimed --> DUP[Skip: duplicate]
  C -- claimed --> F{Fraud rules}
  F -- fraud --> REJ[Outcome: rejected + reason]
  F -- ok --> T[DB transfer]
  T -- duplicate in DB --> DUP
  T -- rejected --> REJ
  T -- ok --> OK[Outcome: succeeded]
  T -- error after retries --> REL[Release Redis claim] --> DLQ2[[DLQ: PROCESSING_FAILED]]
  OK --> PUB[Publish outcome event]
  REJ --> PUB
  PUB -- error after retries --> DLQ3[[DLQ: PUBLISH_FAILED<br/>claim kept, money already moved]]
  PUB -- ok --> END([Offset committed])
  DUP --> END
```

### Database transfer sub-flow

```mermaid
flowchart TD
  S([BEGIN]) --> I[INSERT processed_events<br/>ON CONFLICT DO NOTHING]
  I -- 0 rows --> D[Return duplicate] --> RB([ROLLBACK])
  I -- 1 row --> L[SELECT both users<br/>ORDER BY id FOR UPDATE]
  L --> U1{Sender exists?}
  U1 -- no --> X1[rejected: SENDER_NOT_FOUND]
  U1 -- yes --> U2{Receiver exists?}
  U2 -- no --> X2[rejected: RECEIVER_NOT_FOUND]
  U2 -- yes --> U3{Balance >= amount?}
  U3 -- no --> X3[rejected: INSUFFICIENT_BALANCE]
  U3 -- yes --> M[UPDATE sender balance - amount<br/>UPDATE receiver balance + amount]
  M --> OK[outcome = succeeded]
  X1 --> W
  X2 --> W
  X3 --> W
  OK --> W[UPDATE processed_events SET outcome]
  W --> CM([COMMIT])
```

### Fraud rules sub-flow

Defaults: rate limit **5 per 60s**, max amount **10000**, 3 retries — all overridable via environment variables.

```mermaid
flowchart TD
  S([Fraud check]) --> R[Atomic INCR fraud:rate:userId<br/>set TTL on first hit]
  R --> Q1{count > FRAUD_RATE_LIMIT<br/>default 5 per 60s?}
  Q1 -- yes --> F1[RATE_LIMIT_EXCEEDED]
  Q1 -- no --> Q2{amount <= 0?}
  Q2 -- yes --> F2[INVALID_AMOUNT]
  Q2 -- no --> Q3{amount > FRAUD_MAX_AMOUNT<br/>default 10000?}
  Q3 -- yes --> F3[AMOUNT_LIMIT_EXCEEDED]
  Q3 -- no --> Q4{sender == receiver?}
  Q4 -- yes --> F4[SELF_TRANSFER]
  Q4 -- no --> OK([Not fraud: continue to transfer])
  F1 --> M[fraud_detected_total++ then publish transaction.failed]
  F2 --> M
  F3 --> M
  F4 --> M
```

### Retry and DLQ sub-flow

```mermaid
flowchart TD
  S([Stage: claim, fraud, transfer or publish]) --> TRY[Attempt]
  TRY -- success --> NEXT([Next stage])
  TRY -- error --> Q{Attempts left?<br/>RETRIES + 1 total}
  Q -- yes --> BO[processing_retries_total++<br/>wait: exponential backoff + jitter<br/>RETRY_MIN_MS to RETRY_MAX_MS]
  BO --> TRY
  Q -- no --> X{Which stage?}
  X -- claim, fraud, transfer --> REL[Release Redis claim] --> DLQ[Send ONE message to DLQ.transaction<br/>reason, attempts, source offset, raw payload]
  X -- publish --> KEEP[Keep claim] --> DLQ
  DLQ --> DC[DLQ consumer: dlq_messages_total++<br/>log error, never reprocess]
  DLQ -- DLQ write itself fails --> RED([Throw: offset not committed, Kafka redelivers])
  DC --> REP[Operator fixes cause, replays payload<br/>to transaction.requested]
```

## Monitoring
| Endpoint | Purpose |
|---|---|
| `GET /health` | liveness |
| `GET /health/ready` | Postgres/Redis/Kafka + consumers; 503 when degraded |
| `GET /metrics` | Prometheus |

Key metrics: `transactions_processed_total{outcome}`, `transactions_rejected_total{reason}`, `fraud_detected_total{reason}`, `transaction_processing_duration_seconds`, `transaction_end_to_end_seconds`, `processing_retries_total{stage}`, `dlq_published_total` / `dlq_messages_total`, `kafka_consumer_lag`, `kafka_consumer_up`, `dependency_up`, `http_request_duration_seconds`. Alert rules: `monitoring/alerts.yml`. Logs are JSON lines with `eventId` / `transactionId` (`LOG_FORMAT=pretty` for dev).

```mermaid
flowchart LR
  subgraph Services
    P[Producer]
    C[Consumer]
  end
  P & C --> H1[/health: liveness/]
  P & C --> H2[/health/ready: Postgres, Redis, Kafka, consumers/]
  P & C --> M[/metrics/]
  C --> LAG[Kafka lag collector<br/>every 15s]
  LAG --> M
  M --> PR[(Prometheus<br/>scrape 5s)]
  PR --> AL[alerts.yml: ServiceDown, DependencyDown,<br/>DeadLettersCreated, ConsumerLagHigh,<br/>HighRejectionRate, SlowProcessing, RetriesSpiking]
  PR --> G[Grafana dashboard<br/>Transaction Pipeline]
  C --> LG[JSON logs with eventId + transactionId]
  P --> LG
```

## DLQ
Envelope: `{eventId, transactionId, reason, error, attempts, source{topic,partition,offset}, payload, service, failedAt}`. `payload` is the original message verbatim: to replay, republish it to `transaction.requested` after fixing the cause. The DLQ consumer only counts and logs; it never re-processes automatically.

## Tests
`npm test` (unit) and `npm run test:integration` in each service. Consumer integration tests need Postgres + Redis (`POSTGRES_*`, `REDIS_*` env vars).
