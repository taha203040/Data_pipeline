import { Inject, Injectable, OnApplicationBootstrap } from '@nestjs/common';
import { TOPICS } from '../common/constants';
import { AppLogger } from '../common/logger/app-logger.service';
import { APP_CONFIG, type AppConfig } from '../config/app.config';
import { KafkaConsumerService } from '../kafka/kafka-consumer.service';
import { MetricsService } from '../monitoring/metrics.service';

interface OutcomeEvent {
  transactionId?: string;
  eventId?: string;
  reason?: string;
  createdAt?: string | null;
}

/** Tracks the final state of every transaction: logs it and records outcome + end-to-end latency metrics. */
@Injectable()
export class TransactionStateConsumer implements OnApplicationBootstrap {
  constructor(
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    private readonly consumers: KafkaConsumerService,
    private readonly metrics: MetricsService,
    private readonly logger: AppLogger,
  ) {}

  async onApplicationBootstrap() {
    await this.consumers.subscribe({
      groupId: this.config.kafka.groupId,
      topics: [TOPICS.TRANSACTION_SUCCEEDED, TOPICS.TRANSACTION_FAILED],
      handler: (msg) => {
        let event: OutcomeEvent;
        try {
          event = JSON.parse(msg.value) as OutcomeEvent;
        } catch {
          this.logger.warn('Ignoring unparsable outcome event', {
            topic: msg.topic,
            offset: msg.offset,
          });
          return Promise.resolve();
        }
        const status =
          msg.topic === TOPICS.TRANSACTION_SUCCEEDED ? 'succeeded' : 'failed';
        this.metrics.transactionOutcomes.inc({ status });
        if (status === 'failed')
          this.metrics.transactionFailures.inc({
            reason: event.reason ?? 'UNKNOWN',
          });
        if (event.createdAt) {
          const seconds = (Date.now() - Date.parse(event.createdAt)) / 1000;
          if (Number.isFinite(seconds) && seconds >= 0)
            this.metrics.endToEnd.observe(seconds);
        }
        this.logger.info('Transaction state received', {
          status,
          transactionId: event.transactionId,
          eventId: event.eventId,
          reason: event.reason,
        });
        return Promise.resolve();
      },
    });
  }
}
