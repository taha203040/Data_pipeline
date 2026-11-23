import { Inject, Injectable } from '@nestjs/common';
import {
  Counter,
  Gauge,
  Histogram,
  Registry,
  collectDefaultMetrics,
} from 'prom-client';
import { APP_CONFIG, type AppConfig } from '../config/app.config';

/** Latency buckets (seconds) tuned for DB + Kafka work, including retry back-off. */
const DURATION_BUCKETS = [
  0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
];

/**
 * Single place where every metric is declared, so names/labels stay consistent
 * and the Grafana dashboard / alert rules have one source of truth.
 */
@Injectable()
export class MetricsService {
  readonly registry = new Registry();

  // --- business -------------------------------------------------------------
  /** outcome: succeeded | rejected | duplicate | dlq */
  readonly transactionsProcessed: Counter<'outcome'>;
  /** reason: SELF_TRANSFER | RATE_LIMIT_EXCEEDED | INSUFFICIENT_BALANCE | ... */
  readonly transactionsRejected: Counter<'reason'>;
  readonly fraudDetected: Counter<'reason'>;
  readonly processingDuration: Histogram<'outcome'>;
  readonly inFlight: Gauge;
  /** stage: claim | fraud | transfer | publish */
  readonly retries: Counter<'stage'>;
  readonly idempotencyClaims: Counter<'result'>;

  // --- dead-letter queue ----------------------------------------------------
  /** Messages this service wrote to the DLQ. */
  readonly dlqPublished: Counter<'reason'>;
  /** Messages the DLQ consumer read back (the original `dlq_messages_total`). */
  readonly dlqMessages: Counter<'reason'>;

  // --- kafka ----------------------------------------------------------------
  readonly kafkaConsumed: Counter<'topic' | 'status'>;
  readonly kafkaProduced: Counter<'topic' | 'status'>;
  readonly kafkaProduceDuration: Histogram<'topic'>;
  readonly kafkaConsumerUp: Gauge<'group'>;
  readonly kafkaConsumerCrashes: Counter<'group'>;
  readonly kafkaRebalances: Counter<'group'>;
  readonly kafkaLag: Gauge<'group' | 'topic' | 'partition'>;
  readonly kafkaLagTotal: Gauge<'group' | 'topic'>;

  // --- dependencies / http --------------------------------------------------
  readonly dependencyUp: Gauge<'dependency'>;
  readonly httpRequests: Counter<'method' | 'route' | 'status'>;
  readonly httpDuration: Histogram<'method' | 'route' | 'status'>;

  private dependencyProbe?: () => Promise<Record<string, boolean>>;

  /** HealthService registers how to probe dependencies; keeps this class free of infra imports. */
  setDependencyProbe(probe: () => Promise<Record<string, boolean>>) {
    this.dependencyProbe = probe;
  }

  constructor(@Inject(APP_CONFIG) config: AppConfig) {
    // eslint-disable-next-line @typescript-eslint/no-this-alias
    const self = this;
    const registers = [this.registry];
    this.registry.setDefaultLabels({ service: config.serviceName });
    collectDefaultMetrics({ register: this.registry });

    this.transactionsProcessed = new Counter({
      name: 'transactions_processed_total',
      help: 'Transactions handled, by final outcome',
      labelNames: ['outcome'],
      registers,
    });
    this.transactionsRejected = new Counter({
      name: 'transactions_rejected_total',
      help: 'Transactions rejected (published as transaction.failed), by reason',
      labelNames: ['reason'],
      registers,
    });
    this.fraudDetected = new Counter({
      name: 'fraud_detected_total',
      help: 'Fraud rule hits, by rule',
      labelNames: ['reason'],
      registers,
    });
    this.processingDuration = new Histogram({
      name: 'transaction_processing_duration_seconds',
      help: 'Time from message receipt to final outcome (includes retry back-off)',
      labelNames: ['outcome'],
      buckets: DURATION_BUCKETS,
      registers,
    });
    this.inFlight = new Gauge({
      name: 'transactions_in_flight',
      help: 'Transactions currently being processed',
      registers,
    });
    this.retries = new Counter({
      name: 'processing_retries_total',
      help: 'Retry attempts, by pipeline stage',
      labelNames: ['stage'],
      registers,
    });
    this.idempotencyClaims = new Counter({
      name: 'idempotency_claims_total',
      help: 'Redis idempotency claim attempts, by result',
      labelNames: ['result'],
      registers,
    });

    this.dlqPublished = new Counter({
      name: 'dlq_published_total',
      help: 'Messages sent to the DLQ by this service, by reason',
      labelNames: ['reason'],
      registers,
    });
    this.dlqMessages = new Counter({
      name: 'dlq_messages_total',
      help: 'Messages consumed from the DLQ topic, by reason',
      labelNames: ['reason'],
      registers,
    });

    this.kafkaConsumed = new Counter({
      name: 'kafka_messages_consumed_total',
      help: 'Kafka messages consumed, by topic and handler status',
      labelNames: ['topic', 'status'],
      registers,
    });
    this.kafkaProduced = new Counter({
      name: 'kafka_messages_produced_total',
      help: 'Kafka messages produced, by topic and status',
      labelNames: ['topic', 'status'],
      registers,
    });
    this.kafkaProduceDuration = new Histogram({
      name: 'kafka_produce_duration_seconds',
      help: 'Kafka produce latency',
      labelNames: ['topic'],
      buckets: DURATION_BUCKETS,
      registers,
    });
    this.kafkaConsumerUp = new Gauge({
      name: 'kafka_consumer_up',
      help: '1 while the consumer group member is running, 0 after crash/disconnect',
      labelNames: ['group'],
      registers,
    });
    this.kafkaConsumerCrashes = new Counter({
      name: 'kafka_consumer_crashes_total',
      help: 'Consumer crash events',
      labelNames: ['group'],
      registers,
    });
    this.kafkaRebalances = new Counter({
      name: 'kafka_consumer_rebalances_total',
      help: 'Consumer group (re)joins',
      labelNames: ['group'],
      registers,
    });
    this.kafkaLag = new Gauge({
      name: 'kafka_consumer_lag',
      help: 'Messages behind the log end offset, per partition',
      labelNames: ['group', 'topic', 'partition'],
      registers,
    });
    this.kafkaLagTotal = new Gauge({
      name: 'kafka_consumer_lag_total',
      help: 'Messages behind the log end offset, summed over partitions',
      labelNames: ['group', 'topic'],
      registers,
    });

    this.dependencyUp = new Gauge({
      name: 'dependency_up',
      help: '1 if the dependency answered its health probe on the last scrape',
      labelNames: ['dependency'],
      registers,
      // Runs on every scrape so the value is never stale.
      async collect() {
        if (!self.dependencyProbe) return;
        const result = await self.dependencyProbe();
        for (const [dependency, up] of Object.entries(result))
          this.set({ dependency }, up ? 1 : 0);
      },
    });
    this.httpRequests = new Counter({
      name: 'http_requests_total',
      help: 'HTTP requests',
      labelNames: ['method', 'route', 'status'],
      registers,
    });
    this.httpDuration = new Histogram({
      name: 'http_request_duration_seconds',
      help: 'HTTP request latency',
      labelNames: ['method', 'route', 'status'],
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
      registers,
    });
  }

  /** Start a timer; call the returned function with labels to record seconds. */
  startTimer(): () => number {
    const start = process.hrtime.bigint();
    return () => Number(process.hrtime.bigint() - start) / 1e9;
  }
}
