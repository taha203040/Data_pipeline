export interface RetryOptions {
  /** Number of retries after the first attempt (total attempts = retries + 1). */
  retries: number;
  minMs: number;
  maxMs: number;
  /** Called before each wait; use it for logging / metrics. */
  onRetry?: (error: unknown, attempt: number, delayMs: number) => void;
  /** Return false to stop retrying immediately (non-transient error). */
  shouldRetry?: (error: unknown) => boolean;
  sleep?: (ms: number) => Promise<void>;
}

export class RetryExhaustedError extends Error {
  constructor(
    public readonly attempts: number,
    public readonly cause: unknown,
  ) {
    super(
      `Gave up after ${attempts} attempt(s): ${cause instanceof Error ? cause.message : String(cause)}`,
    );
    this.name = 'RetryExhaustedError';
  }
}

const defaultSleep = (ms: number) =>
  new Promise<void>((r) => setTimeout(r, ms));

/**
 * Exponential backoff with full jitter. Small, dependency-free replacement for
 * p-retry (v8 is ESM-only which does not play well with a CommonJS Nest build).
 */
export async function retry<T>(
  fn: (attempt: number) => Promise<T>,
  opts: RetryOptions,
): Promise<T> {
  const sleep = opts.sleep ?? defaultSleep;
  const maxAttempts = opts.retries + 1;
  let lastError: unknown;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      return await fn(attempt);
    } catch (err) {
      lastError = err;
      const retryable = opts.shouldRetry ? opts.shouldRetry(err) : true;
      if (!retryable || attempt === maxAttempts) {
        throw new RetryExhaustedError(attempt, err);
      }
      const exp = Math.min(opts.maxMs, opts.minMs * 2 ** (attempt - 1));
      const delay = Math.round(
        opts.minMs + Math.random() * Math.max(0, exp - opts.minMs),
      );
      opts.onRetry?.(err, attempt, delay);
      await sleep(delay);
    }
  }
  /* istanbul ignore next */
  throw new RetryExhaustedError(maxAttempts, lastError);
}
