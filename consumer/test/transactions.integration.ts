/**
 * Runs the real TransactionProcessor against real Postgres + Redis (Kafka is
 * replaced by an in-memory recorder). Connection settings come from the same
 * POSTGRES_* / REDIS_* variables the service uses.
 */
import { Test } from '@nestjs/testing';
import { DataSource } from 'typeorm';
import { TypeOrmModule } from '@nestjs/typeorm';
import Redis from 'ioredis';
import { randomUUID } from 'crypto';
import { APP_CONFIG, loadConfig } from '../src/config/app.config';
import { AppLogger } from '../src/common/logger/app-logger.service';
import { MetricsService } from '../src/monitoring/metrics.service';
import { REDIS_CLIENT } from '../src/redis/redis.constants';
import { IdempotencyService } from '../src/idempotency/idempotency.service';
import { FraudDetectionService } from '../src/fraud-detection/fraud-detection.service';
import { TransferService } from '../src/transactions/transfer.service';
import { TransactionProcessor } from '../src/transactions/transaction.processor';
import { KafkaProducerService } from '../src/kafka/kafka-producer.service';
import { User } from '../src/transactions/entities/user.entity';
import { ProcessedEvent } from '../src/transactions/entities/processed-event.entity';
import { TOPICS } from '../src/common/constants';

const config = loadConfig({
  ...process.env,
  LOG_LEVEL: 'error',
  RETRIES: '1',
  RETRY_MIN_MS: '1',
  RETRY_MAX_MS: '2',
});

describe('transaction pipeline (postgres + redis)', () => {
  let ds: DataSource;
  let redis: Redis;
  let processor: TransactionProcessor;
  let sent: Array<{ topic: string; key: string; value: any }>;

  const seed = async (balance: string) => {
    const id = randomUUID();
    await ds.query(
      `INSERT INTO users (id, balance, name) VALUES ($1, $2, 'u')`,
      [id, balance],
    );
    return id;
  };
  const balanceOf = async (id: string) =>
    (await ds.query(`SELECT balance FROM users WHERE id=$1`, [id]))[0]
      .balance as string;
  const request = (
    userId: string,
    receiverId: string,
    amount: number,
    eventId = randomUUID(),
  ) => ({
    topic: TOPICS.TRANSACTION_REQUESTED,
    partition: 0,
    offset: '0',
    key: null,
    value: JSON.stringify({
      transactionId: randomUUID(),
      eventId,
      userId,
      receiverId,
      amount,
    }),
  });

  beforeAll(async () => {
    const mod = await Test.createTestingModule({
      imports: [
        TypeOrmModule.forRoot({
          type: 'postgres',
          host: config.postgres.host,
          port: config.postgres.port,
          username: config.postgres.username,
          password: config.postgres.password,
          database: config.postgres.database,
          entities: [User, ProcessedEvent],
          synchronize: true,
        }),
      ],
      providers: [
        { provide: APP_CONFIG, useValue: config },
        {
          provide: REDIS_CLIENT,
          useFactory: () =>
            new Redis({ host: config.redis.host, port: config.redis.port }),
        },
        {
          provide: KafkaProducerService,
          useValue: {
            send: async (topic: string, key: string, value: unknown) =>
              void sent.push({ topic, key, value }),
          },
        },
        AppLogger,
        MetricsService,
        IdempotencyService,
        FraudDetectionService,
        TransferService,
        TransactionProcessor,
      ],
    }).compile();
    ds = mod.get(DataSource);
    redis = mod.get(REDIS_CLIENT);
    processor = mod.get(TransactionProcessor);
  });

  beforeEach(async () => {
    sent = [];
    await redis.flushdb();
  });

  afterAll(async () => {
    await redis.quit();
    await ds.destroy();
  });

  it('creates the processed_events table (it was missing from the original entity list) and a NUMERIC balance', async () => {
    const t = await ds.query(
      `SELECT to_regclass('public.processed_events') AS t`,
    );
    expect(t[0].t).toBe('processed_events');
    const c = await ds.query(
      `SELECT data_type FROM information_schema.columns WHERE table_name='users' AND column_name='balance'`,
    );
    expect(c[0].data_type).toBe('numeric');
  });

  it('moves money and publishes transaction.succeeded', async () => {
    const [a, b] = [await seed('100.00'), await seed('5.50')];
    const msg = request(a, b, 40.25);
    await processor.handle(msg);
    expect(await balanceOf(a)).toBe('59.75');
    expect(await balanceOf(b)).toBe('45.75');
    expect(sent.map((s) => s.topic)).toEqual([TOPICS.TRANSACTION_SUCCEEDED]);
    const rec = await ds.query(
      `SELECT outcome FROM processed_events WHERE event_id=$1`,
      [JSON.parse(msg.value).eventId],
    );
    expect(rec[0].outcome).toBe('succeeded');
  });

  it('REGRESSION: insufficient balance changes nothing and publishes transaction.failed (was: success)', async () => {
    const [a, b] = [await seed('10.00'), await seed('0.00')];
    await processor.handle(request(a, b, 10.01));
    expect(await balanceOf(a)).toBe('10.00');
    expect(await balanceOf(b)).toBe('0.00');
    expect(sent).toHaveLength(1);
    expect(sent[0].topic).toBe(TOPICS.TRANSACTION_FAILED);
    expect(sent[0].value.reason).toBe('INSUFFICIENT_BALANCE');
  });

  it('allows spending the exact balance', async () => {
    const [a, b] = [await seed('10.10'), await seed('0.00')];
    await processor.handle(request(a, b, 10.1));
    expect(await balanceOf(a)).toBe('0.00');
  });

  it('rejects an unknown receiver without moving money', async () => {
    const a = await seed('50.00');
    await processor.handle(request(a, randomUUID(), 5));
    expect(await balanceOf(a)).toBe('50.00');
    expect(sent[0].value.reason).toBe('RECEIVER_NOT_FOUND');
  });

  it('applies a redelivered event once (redis claim)', async () => {
    const [a, b] = [await seed('100.00'), await seed('0.00')];
    const msg = request(a, b, 30);
    await processor.handle(msg);
    await processor.handle(msg);
    expect(await balanceOf(a)).toBe('70.00');
    expect(sent).toHaveLength(1);
  });

  it('applies a redelivered event once even if Redis lost the claim (database guard)', async () => {
    const [a, b] = [await seed('100.00'), await seed('0.00')];
    const msg = request(a, b, 30);
    await processor.handle(msg);
    await redis.flushdb();
    await processor.handle(msg);
    expect(await balanceOf(a)).toBe('70.00');
    expect(await balanceOf(b)).toBe('30.00');
    expect(sent).toHaveLength(1);
  });

  it('survives concurrent opposing transfers: no deadlock, exact final balances', async () => {
    const [a, b] = [await seed('1000.00'), await seed('1000.00')];
    const saved = config.fraud.rateLimit;
    config.fraud.rateLimit = 1000; // this test is about row locking, not rate limiting
    try {
      await Promise.all(
        Array.from({ length: 20 }, (_, i) => {
          const [from, to] = i % 2 === 0 ? [a, b] : [b, a];
          return processor.handle(request(from, to, 10 + i));
        }),
      );
    } finally {
      config.fraud.rateLimit = saved;
    }
    const outOfA = Array.from({ length: 20 }, (_, i) => i)
      .filter((i) => i % 2 === 0)
      .reduce((s, i) => s + 10 + i, 0);
    const intoA = Array.from({ length: 20 }, (_, i) => i)
      .filter((i) => i % 2 === 1)
      .reduce((s, i) => s + 10 + i, 0);
    expect(Number(await balanceOf(a))).toBe(1000 - outOfA + intoA);
    expect(Number(await balanceOf(a)) + Number(await balanceOf(b))).toBe(2000);
    expect(
      sent.filter((s) => s.topic === TOPICS.TRANSACTION_SUCCEEDED),
    ).toHaveLength(20);
    expect(sent.filter((s) => s.topic === TOPICS.DLQ)).toHaveLength(0);
  });

  it('rate limits per user and the counter always has a TTL', async () => {
    const [a, b] = [await seed('1000.00'), await seed('0.00')];
    for (let i = 0; i < 6; i++) await processor.handle(request(a, b, 1));
    const reasons = sent.map((s) => s.value.reason ?? 'ok');
    expect(reasons).toEqual([
      'ok',
      'ok',
      'ok',
      'ok',
      'ok',
      'RATE_LIMIT_EXCEEDED',
    ]);
    expect(await redis.ttl(`fraud:rate:${a}`)).toBeGreaterThan(0);
  });

  it('flags self transfer and over-limit amounts as transaction.failed', async () => {
    const a = await seed('50000.00');
    await processor.handle(request(a, a, 5));
    await processor.handle(request(a, await seed('0'), 10_001));
    expect(sent.map((s) => s.value.reason)).toEqual([
      'SELF_TRANSFER',
      'AMOUNT_LIMIT_EXCEEDED',
    ]);
  });

  it('writes one DLQ message and releases the claim when Postgres is unusable', async () => {
    const [a, b] = [await seed('10.00'), await seed('0.00')];
    const msg = request(a, b, 1);
    const spy = jest
      .spyOn(TransferService.prototype, 'execute')
      .mockRejectedValue(new Error('connection refused'));
    await processor.handle(msg);
    spy.mockRestore();
    expect(sent.map((s) => s.topic)).toEqual([TOPICS.DLQ]);
    expect(sent[0].value).toMatchObject({
      reason: 'PROCESSING_FAILED',
      attempts: 2,
    });
    // claim released => the same event can be replayed and now succeeds
    await processor.handle(msg);
    expect(await balanceOf(a)).toBe('9.00');
  });
});
