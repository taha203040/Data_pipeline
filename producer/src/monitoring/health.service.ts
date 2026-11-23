import { Injectable } from '@nestjs/common';
import { KafkaClient } from '../kafka/kafka.client';
import { KafkaConsumerService } from '../kafka/kafka-consumer.service';
import { MetricsService } from './metrics.service';

export interface ReadinessReport {
  status: 'ok' | 'degraded';
  dependencies: Record<string, { status: 'up' | 'down'; error?: string }>;
  consumers: Record<string, string>;
  uptimeSeconds: number;
  timestamp: string;
}

@Injectable()
export class HealthService {
  constructor(
    private readonly kafka: KafkaClient,
    private readonly consumers: KafkaConsumerService,
    private readonly metrics: MetricsService,
  ) {
    this.metrics.setDependencyProbe(async () => {
      const r = await this.readiness();
      return Object.fromEntries(
        Object.entries(r.dependencies).map(([k, v]) => [k, v.status === 'up']),
      );
    });
  }

  async readiness(): Promise<ReadinessReport> {
    const dependencies: ReadinessReport['dependencies'] = {};
    try {
      await Promise.race([
        this.kafka.ping(),
        new Promise((_, rej) =>
          setTimeout(
            () => rej(new Error('kafka probe timed out')),
            2000,
          ).unref(),
        ),
      ]);
      dependencies.kafka = { status: 'up' };
    } catch (err) {
      dependencies.kafka = {
        status: 'down',
        error: err instanceof Error ? err.message : String(err),
      };
    }
    const consumers = this.consumers.status();
    const healthy =
      dependencies.kafka.status === 'up' &&
      Object.values(consumers).every((s) => s === 'running');
    return {
      status: healthy ? 'ok' : 'degraded',
      dependencies,
      consumers,
      uptimeSeconds: Math.round(process.uptime()),
      timestamp: new Date().toISOString(),
    };
  }
}
