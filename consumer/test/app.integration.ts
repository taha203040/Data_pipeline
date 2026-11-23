/**
 * Boots the real AppModule (DI graph, config, TypeORM, Redis, HTTP, metrics)
 * with only the Kafka network layer replaced, then pushes a message through the
 * registered consumer handler.
 */
import { Test } from '@nestjs/testing';
import { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { randomUUID } from 'crypto';
import { DataSource } from 'typeorm';
import { AppModule } from '../src/app.module';
import { KafkaClient } from '../src/kafka/kafka.client';
import { KafkaProducerService } from '../src/kafka/kafka-producer.service';
import {
  KafkaConsumerService,
  Subscription,
} from '../src/kafka/kafka-consumer.service';
import { TOPICS } from '../src/common/constants';

describe('consumer app boot', () => {
  let app: INestApplication;
  const sent: Array<{ topic: string; key: string; value: any }> = [];
  const subs: Subscription[] = [];
  let kafkaUp = true;

  beforeAll(async () => {
    const mod = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(KafkaClient)
      .useValue({
        ping: async () => {
          if (!kafkaUp) throw new Error('broker unreachable');
        },
        admin: () => ({}),
      })
      .overrideProvider(KafkaProducerService)
      .useValue({
        send: async (topic: string, key: string, value: any) =>
          void sent.push({ topic, key, value }),
      })
      .overrideProvider(KafkaConsumerService)
      .useValue({
        subscribe: async (s: Subscription) => void subs.push(s),
        status: () => ({
          'transaction-group': 'running',
          'dlq-group': 'running',
        }),
        subscriptions: () => [],
      })
      .compile();
    app = mod.createNestApplication();
    await app.init();
  });
  afterAll(async () => app.close());

  it('registers both consumers on the documented groups/topics', () => {
    expect(subs.map((s) => [s.groupId, s.topics])).toEqual([
      ['transaction-group', [TOPICS.TRANSACTION_REQUESTED]],
      ['dlq-group', [TOPICS.DLQ]],
    ]);
  });

  it('GET /health is always 200', async () => {
    const res = await request(app.getHttpServer()).get('/health').expect(200);
    expect(res.body.status).toBe('ok');
  });

  it('GET /health/ready reports every dependency and flips to 503 when one is down', async () => {
    const ok = await request(app.getHttpServer())
      .get('/health/ready')
      .expect(200);
    expect(ok.body.dependencies).toEqual({
      postgres: { status: 'up' },
      redis: { status: 'up' },
      kafka: { status: 'up' },
    });
    kafkaUp = false;
    const bad = await request(app.getHttpServer())
      .get('/health/ready')
      .expect(503);
    expect(bad.body.status).toBe('degraded');
    expect(bad.body.dependencies.kafka).toMatchObject({
      status: 'down',
      error: 'broker unreachable',
    });
    kafkaUp = true;
  });

  it('processes a message end to end and exposes it on /metrics', async () => {
    const ds = app.get(DataSource);
    const [a, b] = [randomUUID(), randomUUID()];
    await ds.query(
      `INSERT INTO users (id, balance, name) VALUES ($1,'50.00','a'), ($2,'0.00','b')`,
      [a, b],
    );
    const main = subs.find((s) => s.groupId === 'transaction-group')!;
    await main.handler({
      topic: TOPICS.TRANSACTION_REQUESTED,
      partition: 0,
      offset: '1',
      key: null,
      value: JSON.stringify({
        transactionId: randomUUID(),
        eventId: randomUUID(),
        userId: a,
        receiverId: b,
        amount: 20,
      }),
    });
    expect(sent.at(-1)!.topic).toBe(TOPICS.TRANSACTION_SUCCEEDED);

    const dlq = subs.find((s) => s.groupId === 'dlq-group')!;
    await dlq.handler({
      topic: TOPICS.DLQ,
      partition: 0,
      offset: '0',
      key: 'k',
      value: JSON.stringify({ reason: 'PROCESSING_FAILED', eventId: 'e' }),
    });

    const res = await request(app.getHttpServer()).get('/metrics').expect(200);
    expect(res.headers['content-type']).toContain('text/plain');
    const text = res.text;
    expect(text).toMatch(
      /transactions_processed_total\{outcome="succeeded",service="consumer-service"\} 1/,
    );
    expect(text).toMatch(
      /dlq_messages_total\{reason="PROCESSING_FAILED",service="consumer-service"\} 1/,
    );
    expect(text).toMatch(
      /dependency_up\{dependency="postgres",service="consumer-service"\} 1/,
    );
    expect(text).toMatch(
      /dependency_up\{dependency="kafka",service="consumer-service"\} 1/,
    );
    expect(text).toContain('process_cpu_user_seconds_total');
    expect(text).toMatch(
      /http_requests_total\{method="GET",route="\/health",status="200"/,
    );
  });
});
