import { Injectable, OnApplicationShutdown } from '@nestjs/common';
import { Consumer } from 'kafkajs';
import { AppLogger, serializeError } from '../common/logger/app-logger.service';
import { MetricsService } from '../monitoring/metrics.service';
import { KafkaClient } from './kafka.client';

export interface KafkaMessageContext {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  /** Raw message value as UTF-8 text. */
  value: string;
}

export interface Subscription {
  groupId: string;
  topics: string[];
  fromBeginning?: boolean;
  handler: (message: KafkaMessageContext) => Promise<void>;
}

export type ConsumerState = 'starting' | 'running' | 'crashed' | 'stopped';

/**
 * Owns every Kafka consumer in the process: connects, subscribes, tracks
 * state (for /health/ready and `kafka_consumer_up`), counts consumed messages
 * and surfaces crashes/rebalances.
 *
 * If a handler throws, the offset is NOT committed and KafkaJS redelivers -
 * handlers must therefore only throw for infrastructure failures they could
 * not recover from (e.g. the DLQ itself being unreachable).
 */
@Injectable()
export class KafkaConsumerService implements OnApplicationShutdown {
  private readonly consumers: Consumer[] = [];
  private readonly states = new Map<string, ConsumerState>();
  private readonly subs: Array<{ groupId: string; topics: string[] }> = [];

  constructor(
    private readonly client: KafkaClient,
    private readonly metrics: MetricsService,
    private readonly logger: AppLogger,
  ) {}

  async subscribe(sub: Subscription): Promise<void> {
    const { groupId, topics, fromBeginning = false, handler } = sub;
    const consumer = this.client.consumer({ groupId });
    this.states.set(groupId, 'starting');
    this.metrics.kafkaConsumerUp.set({ group: groupId }, 0);

    consumer.on(consumer.events.GROUP_JOIN, (e) => {
      this.setState(groupId, 'running');
      this.metrics.kafkaRebalances.inc({ group: groupId });
      this.logger.info('Consumer joined group', {
        groupId,
        memberId: e.payload.memberId,
        assignment: e.payload.memberAssignment,
      });
    });
    consumer.on(consumer.events.CRASH, (e) => {
      this.setState(groupId, 'crashed');
      this.metrics.kafkaConsumerCrashes.inc({ group: groupId });
      this.logger.error('Consumer crashed', {
        groupId,
        willRestart: e.payload.restart,
        error: serializeError(e.payload.error),
      });
    });
    consumer.on(consumer.events.STOP, () => this.setState(groupId, 'stopped'));

    await consumer.connect();
    await consumer.subscribe({ topics, fromBeginning });
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          await handler({
            topic,
            partition,
            offset: message.offset,
            key: message.key?.toString() ?? null,
            value: message.value?.toString() ?? '',
          });
          this.metrics.kafkaConsumed.inc({ topic, status: 'ok' });
        } catch (err) {
          this.metrics.kafkaConsumed.inc({ topic, status: 'error' });
          this.logger.error('Message handler failed; offset not committed', {
            groupId,
            topic,
            partition,
            offset: message.offset,
            error: serializeError(err),
          });
          throw err;
        }
      },
    });

    this.consumers.push(consumer);
    this.subs.push({ groupId, topics });
  }

  status(): Record<string, ConsumerState> {
    return Object.fromEntries(this.states);
  }

  subscriptions() {
    return this.subs;
  }

  private setState(groupId: string, state: ConsumerState) {
    this.states.set(groupId, state);
    this.metrics.kafkaConsumerUp.set(
      { group: groupId },
      state === 'running' ? 1 : 0,
    );
  }

  async onApplicationShutdown() {
    await Promise.allSettled(this.consumers.map((c) => c.disconnect()));
  }
}
