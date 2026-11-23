import { Inject, Injectable, OnApplicationShutdown } from '@nestjs/common';
import { Admin, Kafka, logLevel } from 'kafkajs';
import { APP_CONFIG, type AppConfig } from '../config/app.config';
import { AppLogger } from '../common/logger/app-logger.service';

/**
 * One shared Kafka client (brokers/clientId from config) instead of every
 * service creating its own `new Kafka({ brokers: ['localhost:9092'] })`.
 * KafkaJS internal logs are routed through AppLogger.
 */
@Injectable()
export class KafkaClient implements OnApplicationShutdown {
  private readonly kafka: Kafka;
  private healthAdmin?: Admin;

  constructor(@Inject(APP_CONFIG) config: AppConfig, logger: AppLogger) {
    this.kafka = new Kafka({
      clientId: config.kafka.clientId,
      brokers: config.kafka.brokers,
      logLevel: logLevel.WARN,
      retry: { initialRetryTime: 300, retries: 10 },
      logCreator:
        () =>
        ({ namespace, level, log }) => {
          // eslint-disable-next-line @typescript-eslint/no-unused-vars
          const { message, timestamp: _t, logger: _l, ...extra } = log;
          const fields = { namespace, ...extra };
          if (level === logLevel.ERROR)
            logger.error(`kafkajs: ${message}`, fields);
          else logger.warn(`kafkajs: ${message}`, fields);
        },
    });
  }

  producer(config?: Parameters<Kafka['producer']>[0]) {
    return this.kafka.producer(config);
  }
  consumer(config: Parameters<Kafka['consumer']>[0]) {
    return this.kafka.consumer(config);
  }
  admin() {
    return this.kafka.admin();
  }

  /** Cheap broker round-trip used by the readiness probe. */
  async ping(): Promise<void> {
    if (!this.healthAdmin) {
      this.healthAdmin = this.kafka.admin();
      await this.healthAdmin.connect();
    }
    try {
      await this.healthAdmin.describeCluster();
    } catch (err) {
      // drop the connection so the next probe reconnects
      await this.healthAdmin.disconnect().catch(() => undefined);
      this.healthAdmin = undefined;
      throw err;
    }
  }

  async onApplicationShutdown() {
    await this.healthAdmin?.disconnect().catch(() => undefined);
  }
}
