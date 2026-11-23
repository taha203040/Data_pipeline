import {
  Injectable,
  OnApplicationShutdown,
  OnModuleInit,
} from '@nestjs/common';
import { IHeaders, Producer } from 'kafkajs';
import { AppLogger } from '../common/logger/app-logger.service';
import { MetricsService } from '../monitoring/metrics.service';
import { KafkaClient } from './kafka.client';

@Injectable()
export class KafkaProducerService
  implements OnModuleInit, OnApplicationShutdown
{
  private readonly producer: Producer;

  constructor(
    client: KafkaClient,
    private readonly metrics: MetricsService,
    private readonly logger: AppLogger,
  ) {
    // idempotent producer: broker de-duplicates internal retries; acks=all implied.
    this.producer = client.producer({
      idempotent: true,
      maxInFlightRequests: 1,
    });
  }

  async onModuleInit() {
    await this.producer.connect();
    this.logger.info('Kafka producer connected');
  }

  async onApplicationShutdown() {
    await this.producer.disconnect();
  }

  async send(
    topic: string,
    key: string,
    value: unknown,
    headers?: IHeaders,
  ): Promise<void> {
    const stop = this.metrics.startTimer();
    try {
      await this.producer.send({
        topic,
        messages: [
          {
            key,
            value: typeof value === 'string' ? value : JSON.stringify(value),
            headers,
          },
        ],
      });
      this.metrics.kafkaProduced.inc({ topic, status: 'ok' });
    } catch (err) {
      this.metrics.kafkaProduced.inc({ topic, status: 'error' });
      throw err;
    } finally {
      this.metrics.kafkaProduceDuration.observe({ topic }, stop());
    }
  }
}
