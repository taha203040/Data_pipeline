import { Inject, Injectable, OnApplicationBootstrap } from '@nestjs/common';
import { TOPICS } from '../../common/constants';
import { AppLogger } from '../../common/logger/app-logger.service';
import { APP_CONFIG, type AppConfig } from '../../config/app.config';
import { KafkaConsumerService } from '../../kafka/kafka-consumer.service';
import { MetricsService } from '../../monitoring/metrics.service';
import { DlqMessage } from '../dto/dlq-message';

/**
 * Observes the dead-letter topic: counts, logs with full context, never re-processes.
 *
 * The original DLQ consumer fed each dead letter straight back into
 * UserService.process() (from the beginning of the topic, on every restart).
 * That is an unbounded retry loop, and it could not even work because the DLQ
 * envelope has a different shape than the request. Replays are now an explicit
 * operator action (see README "DLQ replay").
 */
@Injectable()
export class DlqConsumer implements OnApplicationBootstrap {
  constructor(
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    private readonly consumers: KafkaConsumerService,
    private readonly metrics: MetricsService,
    private readonly logger: AppLogger,
  ) {}

  async onApplicationBootstrap() {
    await this.consumers.subscribe({
      groupId: this.config.kafka.dlqGroupId,
      topics: [TOPICS.DLQ],
      handler: (msg) => {
        let envelope: Partial<DlqMessage> = {};
        try {
          envelope = JSON.parse(msg.value) as Partial<DlqMessage>;
        } catch {
          /* counted as UNKNOWN below */
        }
        const reason = envelope.reason ?? 'UNKNOWN';
        this.metrics.dlqMessages.inc({ reason });
        this.logger.error('Dead letter received', {
          reason,
          eventId: envelope.eventId,
          transactionId: envelope.transactionId,
          attempts: envelope.attempts,
          error: envelope.error,
          source: envelope.source,
          failedAt: envelope.failedAt,
        });
        return Promise.resolve();
      },
    });
  }
}
