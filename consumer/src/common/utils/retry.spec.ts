import { RetryExhaustedError, retry } from './retry';

const base = { retries: 3, minMs: 10, maxMs: 40, sleep: async () => undefined };

describe('retry', () => {
  it('returns immediately on success', async () => {
    const fn = jest.fn().mockResolvedValue('ok');
    await expect(retry(fn, base)).resolves.toBe('ok');
    expect(fn).toHaveBeenCalledTimes(1);
  });

  it('retries transient failures and then succeeds', async () => {
    const fn = jest
      .fn()
      .mockRejectedValueOnce(new Error('a'))
      .mockRejectedValueOnce(new Error('b'))
      .mockResolvedValue('ok');
    const onRetry = jest.fn();
    await expect(retry(fn, { ...base, onRetry })).resolves.toBe('ok');
    expect(fn).toHaveBeenCalledTimes(3);
    expect(onRetry).toHaveBeenCalledTimes(2);
  });

  it('makes retries + 1 attempts then throws RetryExhaustedError carrying the cause', async () => {
    const boom = new Error('boom');
    const fn = jest.fn().mockRejectedValue(boom);
    const err: any = await retry(fn, base).catch((e: unknown) => e as any);
    expect(fn).toHaveBeenCalledTimes(4);
    expect(err).toBeInstanceOf(RetryExhaustedError);
    expect(err.attempts).toBe(4);
    expect(err.cause).toBe(boom);
  });

  it('stops at once when shouldRetry says the error is permanent', async () => {
    const fn = jest.fn().mockRejectedValue(new Error('permanent'));
    const err: any = await retry(fn, {
      ...base,
      shouldRetry: () => false,
    }).catch((e: unknown) => e as any);
    expect(fn).toHaveBeenCalledTimes(1);
    expect(err.attempts).toBe(1);
  });

  it('keeps every delay inside [minMs, maxMs]', async () => {
    const delays: number[] = [];
    await retry(jest.fn().mockRejectedValue(new Error('x')), {
      ...base,
      retries: 6,
      onRetry: (_e, _a, d) => delays.push(d),
    }).catch(() => undefined);
    expect(delays).toHaveLength(6);
    for (const d of delays) {
      expect(d).toBeGreaterThanOrEqual(10);
      expect(d).toBeLessThanOrEqual(40);
    }
  });
});
