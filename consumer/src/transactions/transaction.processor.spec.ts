import { TransactionProcessor } from './transaction.processor';
import { MetricsService } from '../monitoring/metrics.service';
import { loadConfig } from '../config/app.config';
import { TOPICS } from '../common/constants';

const uuid = (n: number) =>
  `00000000-0000-4000-8000-${String(n).padStart(12, '0')}`;
const validEvent = {
  transactionId: uuid(1),
  eventId: uuid(2),
  userId: uuid(3),
  receiverId: uuid(4),
  amount: 25.5,
  createdAt: '2026-11-22T10:00:00.000Z',
};
const msg = (value: unknown) => ({
  topic: TOPICS.TRANSACTION_REQUESTED,
  partition: 0,
  offset: '7',
  key: uuid(1),
  value: typeof value === 'string' ? value : JSON.stringify(value),
});

function build(
  overrides: Partial<{ claim: any; fraud: any; transfer: any; send: any }> = {},
) {
  const config = loadConfig({
    RETRIES: '2',
    RETRY_MIN_MS: '1',
    RETRY_MAX_MS: '2',
    LOG_LEVEL: 'error',
  });
  const metrics = new MetricsService(config);
  const logger: any = {
    info: jest.fn(),
    warn: jest.fn(),
    error: jest.fn(),
    debug: jest.fn(),
  };
  logger.child = () => logger;
  const idempotency: any = {
    claim: overrides.claim ?? jest.fn().mockResolvedValue(true),
    release: jest.fn().mockResolvedValue(undefined),
  };
  const fraud: any = {
    check: overrides.fraud ?? jest.fn().mockResolvedValue({ isFraud: false }),
  };
  const transfer: any = {
    execute:
      overrides.transfer ??
      jest.fn().mockResolvedValue({ status: 'succeeded' }),
  };
  const producer: any = {
    send: overrides.send ?? jest.fn().mockResolvedValue(undefined),
  };
  const processor = new TransactionProcessor(
    config,
    logger,
    metrics,
    idempotency,
    fraud,
    transfer,
    producer,
  );
  return { processor, metrics, idempotency, fraud, transfer, producer };
}

const counter = async (
  m: MetricsService,
  name: string,
  labels: Record<string, string>,
) => {
  const metric = (await m.registry.getMetricsAsJSON()).find(
    (x) => x.name === name,
  )!;
  return (
    (metric.values as any[]).find((v) =>
      Object.entries(labels).every(([k, val]) => v.labels[k] === val),
    )?.value ?? 0
  );
};

describe('TransactionProcessor', () => {
  it('publishes transaction.succeeded and counts it', async () => {
    const t = build();
    await t.processor.handle(msg(validEvent));
    expect(t.producer.send).toHaveBeenCalledTimes(1);
    const [topic, key, body] = t.producer.send.mock.calls[0];
    expect(topic).toBe(TOPICS.TRANSACTION_SUCCEEDED);
    expect(key).toBe(validEvent.transactionId);
    expect(body).toMatchObject({
      transactionId: validEvent.transactionId,
      eventId: validEvent.eventId,
      amount: 25.5,
    });
    expect(
      await counter(t.metrics, 'transactions_processed_total', {
        outcome: 'succeeded',
      }),
    ).toBe(1);
  });

  it('publishes transaction.failed (not succeeded) when the transfer is rejected', async () => {
    const t = build({
      transfer: jest.fn().mockResolvedValue({
        status: 'rejected',
        reason: 'INSUFFICIENT_BALANCE',
      }),
    });
    await t.processor.handle(msg(validEvent));
    const [topic, , body] = t.producer.send.mock.calls[0];
    expect(topic).toBe(TOPICS.TRANSACTION_FAILED);
    expect(body.reason).toBe('INSUFFICIENT_BALANCE');
    expect(
      await counter(t.metrics, 'transactions_rejected_total', {
        reason: 'INSUFFICIENT_BALANCE',
      }),
    ).toBe(1);
  });

  it('short-circuits fraud verdicts to transaction.failed without touching the database', async () => {
    const t = build({
      fraud: jest
        .fn()
        .mockResolvedValue({ isFraud: true, reason: 'SELF_TRANSFER' }),
    });
    await t.processor.handle(msg(validEvent));
    expect(t.transfer.execute).not.toHaveBeenCalled();
    expect(t.producer.send.mock.calls[0][0]).toBe(TOPICS.TRANSACTION_FAILED);
  });

  it('skips duplicates claimed in Redis: no fraud check, no DB, no publish', async () => {
    const t = build({ claim: jest.fn().mockResolvedValue(false) });
    await t.processor.handle(msg(validEvent));
    expect(t.fraud.check).not.toHaveBeenCalled();
    expect(t.transfer.execute).not.toHaveBeenCalled();
    expect(t.producer.send).not.toHaveBeenCalled();
    expect(
      await counter(t.metrics, 'transactions_processed_total', {
        outcome: 'duplicate',
      }),
    ).toBe(1);
  });

  it('skips duplicates detected by the database without publishing', async () => {
    const t = build({
      transfer: jest.fn().mockResolvedValue({ status: 'duplicate' }),
    });
    await t.processor.handle(msg(validEvent));
    expect(t.producer.send).not.toHaveBeenCalled();
  });

  it('retries a transient DB failure and then succeeds without a DLQ message', async () => {
    const transfer = jest
      .fn()
      .mockRejectedValueOnce(new Error('deadlock'))
      .mockResolvedValue({ status: 'succeeded' });
    const t = build({ transfer });
    await t.processor.handle(msg(validEvent));
    expect(transfer).toHaveBeenCalledTimes(2);
    expect(t.producer.send.mock.calls.map((c: any[]) => c[0])).toEqual([
      TOPICS.TRANSACTION_SUCCEEDED,
    ]);
    expect(
      await counter(t.metrics, 'processing_retries_total', {
        stage: 'transfer',
      }),
    ).toBe(1);
  });

  it('after retries are exhausted: releases the claim and writes ONE dead letter', async () => {
    const transfer = jest.fn().mockRejectedValue(new Error('db down'));
    const t = build({ transfer });
    await t.processor.handle(msg(validEvent));
    expect(transfer).toHaveBeenCalledTimes(3); // 1 + RETRIES(2)
    expect(t.idempotency.release).toHaveBeenCalledWith(validEvent.eventId);
    expect(t.producer.send).toHaveBeenCalledTimes(1);
    const [topic, key, body] = t.producer.send.mock.calls[0];
    expect(topic).toBe(TOPICS.DLQ);
    expect(key).toBe(validEvent.eventId);
    expect(body).toMatchObject({
      reason: 'PROCESSING_FAILED',
      attempts: 3,
      error: { message: 'db down' },
      source: {
        topic: TOPICS.TRANSACTION_REQUESTED,
        partition: 0,
        offset: '7',
      },
    });
    expect(JSON.parse(body.payload)).toMatchObject({
      eventId: validEvent.eventId,
    });
    expect(
      await counter(t.metrics, 'dlq_published_total', {
        reason: 'PROCESSING_FAILED',
      }),
    ).toBe(1);
  });

  it('keeps the claim when only the publish fails (money already moved)', async () => {
    const send = jest.fn().mockImplementation(async (topic: string) => {
      if (topic !== TOPICS.DLQ) throw new Error('kafka down');
    });
    const t = build({ send });
    await t.processor.handle(msg(validEvent));
    expect(t.transfer.execute).toHaveBeenCalledTimes(1);
    expect(t.idempotency.release).not.toHaveBeenCalled();
    const last = send.mock.calls[send.mock.calls.length - 1];
    expect(last[0]).toBe(TOPICS.DLQ);
    expect(last[2].reason).toBe('PUBLISH_FAILED');
  });

  it('sends malformed JSON straight to the DLQ without retrying', async () => {
    const t = build();
    await t.processor.handle(msg('{not json'));
    expect(t.idempotency.claim).not.toHaveBeenCalled();
    expect(t.producer.send.mock.calls[0][2]).toMatchObject({
      reason: 'MALFORMED_JSON',
      payload: '{not json',
      eventId: null,
    });
  });

  it('sends schema-invalid payloads to the DLQ, keeping the eventId when it is present', async () => {
    const t = build();
    await t.processor.handle(msg({ ...validEvent, userId: 'not-a-uuid' }));
    const body = t.producer.send.mock.calls[0][2];
    expect(body.reason).toBe('INVALID_PAYLOAD');
    expect(body.eventId).toBe(validEvent.eventId);
    expect(t.transfer.execute).not.toHaveBeenCalled();
  });

  it('propagates the error if the DLQ itself cannot be written (so Kafka redelivers)', async () => {
    const t = build({
      send: jest.fn().mockRejectedValue(new Error('kafka down')),
    });
    await expect(t.processor.handle(msg('{bad'))).rejects.toThrow('kafka down');
  });
});
