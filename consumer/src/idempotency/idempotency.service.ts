import { Inject, Injectable } from '@nestjs/common';
import Redis from 'ioredis';
import { REDIS_CLIENT } from '../redis/redis.constants';
import { MetricsService } from '../monitoring/metrics.service';

const CLAIM_TTL_SECONDS = 86_400;

/**
 * Fast-path duplicate suppression (`SET idem:<eventId> NX EX 86400`).
 * The durable guarantee is the primary key on `processed_events`; Redis just
 * avoids opening a DB transaction for the common duplicate-delivery case.
 */
@Injectable()
export class IdempotencyService {
  constructor(
    @Inject(REDIS_CLIENT) private readonly redis: Redis,
    private readonly metrics: MetricsService,
  ) {}

  /** true = this caller now owns the event, false = already claimed. */
  async claim(eventId: string): Promise<boolean> {
    try {
      const result = await this.redis.set(
        this.key(eventId),
        '1',
        'EX',
        CLAIM_TTL_SECONDS,
        'NX',
      );
      const claimed = result === 'OK';
      this.metrics.idempotencyClaims.inc({
        result: claimed ? 'claimed' : 'duplicate',
      });
      return claimed;
    } catch (err) {
      this.metrics.idempotencyClaims.inc({ result: 'error' });
      throw err;
    }
  }

  /** Give the event back so a retry / DLQ replay can process it. */
  async release(eventId: string): Promise<void> {
    await this.redis.del(this.key(eventId));
  }

  private key(eventId: string) {
    return `idem:${eventId}`;
  }
}
