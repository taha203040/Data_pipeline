import { FraudDetectionService } from './fraud-detection.service';
import { MetricsService } from '../monitoring/metrics.service';
import { loadConfig } from '../config/app.config';

const uuid = (n: number) =>
  `00000000-0000-4000-8000-${String(n).padStart(12, '0')}`;

describe('FraudDetectionService (rules)', () => {
  const config = loadConfig({ LOG_LEVEL: 'error' });
  const dto = (over: object = {}): any => ({
    transactionId: uuid(1),
    eventId: uuid(2),
    userId: uuid(3),
    receiverId: uuid(4),
    amount: 10,
    ...over,
  });
  const make = (count = 1) =>
    new FraudDetectionService(
      { eval: jest.fn().mockResolvedValue(count) } as any,
      config,
      new MetricsService(config),
    );

  it('passes a normal transfer', async () => {
    expect(await make().check(dto())).toEqual({ isFraud: false });
  });
  it.each([
    ['amount 0', { amount: 0 }, 'INVALID_AMOUNT'],
    ['negative amount', { amount: -5 }, 'INVALID_AMOUNT'],
    ['amount over the limit', { amount: 10_000.01 }, 'AMOUNT_LIMIT_EXCEEDED'],
    ['self transfer', { receiverId: uuid(3) }, 'SELF_TRANSFER'],
    [
      'self transfer, different case',
      { receiverId: uuid(3).toUpperCase() },
      'SELF_TRANSFER',
    ],
  ])('flags %s', async (_n, over, reason) => {
    expect(await make().check(dto(over))).toEqual({ isFraud: true, reason });
  });
  it('flags the 6th request inside the window but not the 5th', async () => {
    expect((await make(5).check(dto())).isFraud).toBe(false);
    expect(await make(6).check(dto())).toEqual({
      isFraud: true,
      reason: 'RATE_LIMIT_EXCEEDED',
    });
  });
});
