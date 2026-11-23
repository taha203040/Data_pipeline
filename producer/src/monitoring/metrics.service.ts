import { Inject, Injectable } from '@nestjs/common';
import {
  Counter,
  Gauge,
  Histogram,
  Registry,
  collectDefaultMetrics,
} from 'prom-client';
import { APP_CONFIG, type AppConfig } from '../config/app.config';

const DURATION_BUCKETS = [
  0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
];

@Injectable()
export class MetricsService {
  readonly registry = new Registry();

  /** result: accepted | publish_failed */
  readonly transactionsRequested: Counter<'result'>;
  /** status: succeeded | failed (as reported back by the consumer service) */
  readonly transactionOutcomes: Counter<'status'>;
  /** reason: label of the rejection, only for status=failed */
  readonly transactionFailures: Counter<'reason'>;
  /** createdAt -> outcome event received: the real user-visible latency of the pipeline */
  readonly endToEnd: Histogram;

  readonly kafkaConsumed: Counter<'topic' | 'status'>;
  readonly kafkaProduced: Counter<'topic' | 'status'>;
  readonly kafkaProduceDuration: Histogram<'topic'>;
  readonly kafkaConsumerUp: Gauge<'group'>;
  readonly kafkaConsumerCrashes: Counter<'group'>;
  readonly kafkaRebalances: Counter<'group'>;
  readonly kafkaLag: Gauge<'group' | 'topic' | 'partition'>;
  readonly kafkaLagTotal: Gauge<'group' | 'topic'>;

  readonly dependencyUp: Gauge<'dependency'>;
  readonly httpRequests: Counter<'method' | 'route' | 'status'>;
  readonly httpDuration: Histogram<'method' | 'route' | 'status'>;

  private dependencyProbe?: () => Promise<Record<string, boolean>>;
  setDependencyProbe(probe: () => Promise<Record<string, boolean>>) {
    this.dependencyProbe = probe;
  }

  constructor(@Inject(APP_CONFIG) config: AppConfig) {
    // eslint-disable-next-line @typescript-eslint/no-this-alias
    const self = this;
    const registers = [this.registry];
    this.registry.setDefaultLabels({ service: config.serviceName });
    collectDefaultMetrics({ register: this.registry });

    this.transactionsRequested = new Counter({
      name: 'transactions_requested_total',
      help: 'POST /transactions results',
      labelNames: ['result'],
      registers,
    });
    this.transactionOutcomes = new Counter({
      name: 'transaction_outcomes_total',
      help: 'Outcome events received from the consumer service',
      labelNames: ['status'],
      registers,
    });
    this.transactionFailures = new Counter({
      name: 'transaction_failures_total',
      help: 'Failed transactions by reason',
      labelNames: ['reason'],
      registers,
    });
    this.endToEnd = new Histogram({
      name: 'transaction_end_to_end_seconds',
      help: 'Time from request creation to outcome event',
      buckets: DURATION_BUCKETS,
      registers,
    });

    this.kafkaConsumed = new Counter({
      name: 'kafka_messages_consumed_total',
      help: 'Kafka messages consumed',
      labelNames: ['topic', 'status'],
      registers,
    });
    this.kafkaProduced = new Counter({
      name: 'kafka_messages_produced_total',
      help: 'Kafka messages produced',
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
      help: '1 while the consumer is running',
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
      help: 'Consumer lag per partition',
      labelNames: ['group', 'topic', 'partition'],
      registers,
    });
    this.kafkaLagTotal = new Gauge({
      name: 'kafka_consumer_lag_total',
      help: 'Consumer lag per topic',
      labelNames: ['group', 'topic'],
      registers,
    });

    this.dependencyUp = new Gauge({
      name: 'dependency_up',
      help: '1 if the dependency answered its health probe on the last scrape',
      labelNames: ['dependency'],
      registers,
      async collect() {
        if (!self.dependencyProbe) return;
        for (const [dependency, up] of Object.entries(
          await self.dependencyProbe(),
        ))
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

  startTimer(): () => number {
    const start = process.hrtime.bigint();
    return () => Number(process.hrtime.bigint() - start) / 1e9;
  }
}
