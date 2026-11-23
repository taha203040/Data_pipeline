import { Inject, Injectable } from '@nestjs/common';
import Redis from 'ioredis';
import { APP_CONFIG, type AppConfig } from '../config/app.config';
import { TransferMoneyDto } from '../transactions/dto/transfer-money.dto';
import { MetricsService } from '../monitoring/metrics.service';
import { REDIS_CLIENT } from '../redis/redis.constants';

export type FraudReason =
  | 'RATE_LIMIT_EXCEEDED'
  | 'INVALID_AMOUNT'
  | 'AMOUNT_LIMIT_EXCEEDED'
  | 'SELF_TRANSFER';

export interface FraudResult {
  isFraud: boolean;
  reason?: FraudReason;
}

/** INCR and EXPIRE in one atomic step; the old code did them separately and could leave a counter without a TTL. */
const RATE_LIMIT_SCRIPT = `
local count = redis.call('INCR', KEYS[1])
if count == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
return count
`;

/**
 * Pure decision: returns a verdict, never publishes anything. (The original
 * service also produced the `transaction.failed` event from inside `check`,
 * mixing detection with side effects.)
 */
@Injectable()
export class FraudDetectionService {
  constructor(
    @Inject(REDIS_CLIENT) private readonly redis: Redis,
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    private readonly metrics: MetricsService,
  ) {}

  async check(dto: TransferMoneyDto): Promise<FraudResult> {
    const { rateLimit, rateWindowSeconds, maxAmount } = this.config.fraud;

    const count = (await this.redis.eval(
      RATE_LIMIT_SCRIPT,
      1,
      `fraud:rate:${dto.userId}`,
      String(rateWindowSeconds),
    )) as number;

    let reason: FraudReason | undefined;
    if (count > rateLimit) reason = 'RATE_LIMIT_EXCEEDED';
    else if (dto.amount <= 0) reason = 'INVALID_AMOUNT';
    else if (dto.amount > maxAmount) reason = 'AMOUNT_LIMIT_EXCEEDED';
    else if (dto.userId.toLowerCase() === dto.receiverId.toLowerCase())
      reason = 'SELF_TRANSFER';

    if (reason) {
      this.metrics.fraudDetected.inc({ reason });
      return { isFraud: true, reason };
    }
    return { isFraud: false };
  }
}
