import { Inject, Injectable } from '@nestjs/common';
import { DataSource } from 'typeorm';
import Redis from 'ioredis';
import { REDIS_CLIENT } from '../redis/redis.constants';
import { KafkaClient } from '../kafka/kafka.client';
import { KafkaConsumerService } from '../kafka/kafka-consumer.service';
import { MetricsService } from './metrics.service';

export type DependencyStatus = 'up' | 'down';

export interface ReadinessReport {
  status: 'ok' | 'degraded';
  dependencies: Record<string, { status: DependencyStatus; error?: string }>;
  consumers: Record<string, string>;
  uptimeSeconds: number;
  timestamp: string;
}

const PROBE_TIMEOUT_MS = 2000;

function withTimeout<T>(p: Promise<T>, label: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const t = setTimeout(
      () => reject(new Error(`${label} probe timed out`)),
      PROBE_TIMEOUT_MS,
    );
    p.then(
      (v) => {
        clearTimeout(t);
        resolve(v);
      },
      (e: unknown) => {
        clearTimeout(t);
        reject(e instanceof Error ? e : new Error(String(e)));
      },
    );
  });
}

@Injectable()
export class HealthService {
  constructor(
    private readonly dataSource: DataSource,
    @Inject(REDIS_CLIENT) private readonly redis: Redis,
    private readonly kafka: KafkaClient,
    private readonly consumers: KafkaConsumerService,
    private readonly metrics: MetricsService,
  ) {
    this.metrics.setDependencyProbe(async () => {
      const report = await this.readiness();
      return Object.fromEntries(
        Object.entries(report.dependencies).map(([k, v]) => [
          k,
          v.status === 'up',
        ]),
      );
    });
  }

  async readiness(): Promise<ReadinessReport> {
    const probes: Record<string, () => Promise<unknown>> = {
      postgres: () => this.dataSource.query('SELECT 1'),
      redis: () => this.redis.ping(),
      kafka: () => this.kafka.ping(),
    };

    const dependencies: ReadinessReport['dependencies'] = {};
    await Promise.all(
      Object.entries(probes).map(async ([name, probe]) => {
        try {
          await withTimeout(probe(), name);
          dependencies[name] = { status: 'up' };
        } catch (err) {
          dependencies[name] = {
            status: 'down',
            error: err instanceof Error ? err.message : String(err),
          };
        }
      }),
    );

    const consumers = this.consumers.status();
    const healthy =
      Object.values(dependencies).every((d) => d.status === 'up') &&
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
