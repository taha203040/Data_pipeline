import {
  Inject,
  Injectable,
  OnApplicationBootstrap,
  OnApplicationShutdown,
} from '@nestjs/common';
import { Admin } from 'kafkajs';
import { APP_CONFIG, type AppConfig } from '../config/app.config';
import { AppLogger, serializeError } from '../common/logger/app-logger.service';
import { KafkaClient } from '../kafka/kafka.client';
import { KafkaConsumerService } from '../kafka/kafka-consumer.service';
import { MetricsService } from './metrics.service';

/**
 * Periodically computes consumer lag (log-end offset minus committed offset) for
 * every group/topic this service consumes and exposes it as `kafka_consumer_lag`.
 * Lag is the single most useful signal that the pipeline is falling behind.
 */
@Injectable()
export class KafkaLagCollector
  implements OnApplicationBootstrap, OnApplicationShutdown
{
  private admin?: Admin;
  private timer?: NodeJS.Timeout;
  private running = false;

  constructor(
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    private readonly kafka: KafkaClient,
    private readonly consumers: KafkaConsumerService,
    private readonly metrics: MetricsService,
    private readonly logger: AppLogger,
  ) {}

  onApplicationBootstrap() {
    this.timer = setInterval(
      () => void this.refresh(),
      this.config.kafka.lagRefreshMs,
    );
    this.timer.unref();
  }

  async onApplicationShutdown() {
    if (this.timer) clearInterval(this.timer);
    await this.admin?.disconnect().catch(() => undefined);
  }

  async refresh(): Promise<void> {
    if (this.running) return;
    this.running = true;
    try {
      this.admin ??= this.kafka.admin();
      if (!this.adminConnected) {
        await this.admin.connect();
        this.adminConnected = true;
      }

      this.metrics.kafkaLag.reset();
      this.metrics.kafkaLagTotal.reset();

      for (const { groupId, topics } of this.consumers.subscriptions()) {
        const committed = await this.admin.fetchOffsets({ groupId, topics });
        for (const { topic, partitions } of committed) {
          const ends = await this.admin.fetchTopicOffsets(topic);
          let total = 0;
          for (const p of partitions) {
            const end = ends.find((e) => e.partition === p.partition);
            if (!end) continue;
            // committed offset is "-1" until the group commits for the first time
            const from =
              Number(p.offset) < 0 ? Number(end.low) : Number(p.offset);
            const lag = Math.max(0, Number(end.offset) - from);
            total += lag;
            this.metrics.kafkaLag.set(
              { group: groupId, topic, partition: String(p.partition) },
              lag,
            );
          }
          this.metrics.kafkaLagTotal.set({ group: groupId, topic }, total);
        }
      }
    } catch (err) {
      this.adminConnected = false;
      this.logger.warn('Could not refresh Kafka consumer lag', {
        error: serializeError(err),
      });
    } finally {
      this.running = false;
    }
  }

  private adminConnected = false;
}
