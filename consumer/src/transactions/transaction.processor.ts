import { Inject, Injectable } from '@nestjs/common';
import { validateSync } from 'class-validator';
import { TOPICS } from '../common/constants';
import { AppLogger, serializeError } from '../common/logger/app-logger.service';
import { RetryExhaustedError, retry } from '../common/utils/retry';
import { APP_CONFIG, type AppConfig } from '../config/app.config';
import { FraudDetectionService } from '../fraud-detection/fraud-detection.service';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { KafkaMessageContext } from '../kafka/kafka-consumer.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { MetricsService } from '../monitoring/metrics.service';
import { DlqMessage, DlqReason } from './dto/dlq-message';
import { TransferMoneyDto } from './dto/transfer-money.dto';
import { TransferService } from './transfer.service';
import { TransferOutcome } from './transfer.types';

type Stage = 'claim' | 'fraud' | 'transfer' | 'publish';
type OutcomeLabel = 'succeeded' | 'rejected' | 'duplicate' | 'dlq';

/**
 * Lifecycle of one `transaction.requested` message:
 *
 *   parse/validate ──bad──────────────────────────────────────────► DLQ
 *        │
 *   claim (Redis) ──already claimed──► skip (duplicate)
 *        │
 *   fraud check ─► transfer (DB tx) ──retries exhausted──► release claim ─► DLQ
 *        │
 *   publish transaction.succeeded | transaction.failed ──retries exhausted──► DLQ (claim kept: money already moved)
 *
 * A message is sent to the DLQ exactly once, after retries are exhausted. The
 * original code sent it on every failed attempt and swallowed the error, so the
 * retry loop never actually retried.
 */
@Injectable()
export class TransactionProcessor {
  constructor(
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    private readonly logger: AppLogger,
    private readonly metrics: MetricsService,
    private readonly idempotency: IdempotencyService,
    private readonly fraud: FraudDetectionService,
    private readonly transfer: TransferService,
    private readonly producer: KafkaProducerService,
  ) {}

  async handle(msg: KafkaMessageContext): Promise<void> {
    const stop = this.metrics.startTimer();
    this.metrics.inFlight.inc();
    let label: OutcomeLabel = 'dlq';
    try {
      label = await this.process(msg);
    } finally {
      this.metrics.inFlight.dec();
      this.metrics.transactionsProcessed.inc({ outcome: label });
      this.metrics.processingDuration.observe({ outcome: label }, stop());
    }
  }

  private async process(msg: KafkaMessageContext): Promise<OutcomeLabel> {
    const parsed = this.parse(msg.value);
    if (!parsed.ok) {
      this.logger.warn('Dropping unprocessable message to DLQ', {
        reason: parsed.reason,
        detail: parsed.detail,
        topic: msg.topic,
        partition: msg.partition,
        offset: msg.offset,
      });
      await this.sendToDlq(
        msg,
        parsed.reason,
        new Error(parsed.detail),
        0,
        parsed.partial,
      );
      return 'dlq';
    }

    const dto = parsed.dto;
    const log = this.logger.child({
      eventId: dto.eventId,
      transactionId: dto.transactionId,
    });

    // 1. idempotency claim
    let claimed: boolean;
    try {
      claimed = await this.withRetry('claim', dto, () =>
        this.idempotency.claim(dto.eventId),
      );
    } catch (err) {
      await this.sendToDlq(msg, 'PROCESSING_FAILED', err, attemptsOf(err), dto);
      return 'dlq';
    }
    if (!claimed) {
      log.info('Duplicate event skipped (redis)');
      return 'duplicate';
    }

    // 2. fraud rules + 3. money movement
    let outcome: TransferOutcome;
    try {
      outcome = await this.decide(dto);
    } catch (err) {
      // Nothing was committed: hand the event back so a retry / DLQ replay can run it.
      await this.idempotency.release(dto.eventId).catch((e) =>
        log.warn('Failed to release idempotency claim', {
          error: serializeError(e),
        }),
      );
      log.error('Processing failed after retries', {
        error: serializeError(err),
        attempts: attemptsOf(err),
      });
      await this.sendToDlq(msg, 'PROCESSING_FAILED', err, attemptsOf(err), dto);
      return 'dlq';
    }

    if (outcome.status === 'duplicate') {
      log.info('Duplicate event skipped (database)');
      return 'duplicate';
    }

    // 4. tell the rest of the system what happened
    try {
      await this.withRetry('publish', dto, () =>
        this.publishOutcome(dto, outcome),
      );
    } catch (err) {
      // The DB transaction is already committed, so the claim is kept (never re-apply the transfer).
      log.error('Outcome could not be published', {
        error: serializeError(err),
        outcome,
      });
      await this.sendToDlq(msg, 'PUBLISH_FAILED', err, attemptsOf(err), dto);
      return 'dlq';
    }

    if (outcome.status === 'rejected') {
      this.metrics.transactionsRejected.inc({ reason: outcome.reason });
      log.info('Transaction rejected', { reason: outcome.reason });
      return 'rejected';
    }
    log.info('Transaction succeeded', { amount: dto.amount });
    return 'succeeded';
  }

  private async decide(dto: TransferMoneyDto): Promise<TransferOutcome> {
    const verdict = await this.withRetry('fraud', dto, () =>
      this.fraud.check(dto),
    );
    if (verdict.isFraud) {
      return { status: 'rejected', reason: verdict.reason! };
    }
    return this.withRetry('transfer', dto, () => this.transfer.execute(dto));
  }

  private publishOutcome(dto: TransferMoneyDto, outcome: TransferOutcome) {
    const base = {
      transactionId: dto.transactionId,
      eventId: dto.eventId,
      userId: dto.userId,
      receiverId: dto.receiverId,
      amount: dto.amount,
      createdAt: dto.createdAt ?? null,
      processedAt: new Date().toISOString(),
    };
    if (outcome.status === 'succeeded') {
      return this.producer.send(
        TOPICS.TRANSACTION_SUCCEEDED,
        dto.transactionId,
        base,
      );
    }
    const reason = outcome.status === 'rejected' ? outcome.reason : 'UNKNOWN';
    return this.producer.send(TOPICS.TRANSACTION_FAILED, dto.transactionId, {
      ...base,
      reason,
    });
  }

  private withRetry<T>(
    stage: Stage,
    dto: TransferMoneyDto,
    fn: () => Promise<T>,
  ): Promise<T> {
    const { retries, minMs, maxMs } = this.config.retry;
    return retry(fn, {
      retries,
      minMs,
      maxMs,
      onRetry: (err, attempt, delayMs) => {
        this.metrics.retries.inc({ stage });
        this.logger.warn('Retrying after failure', {
          stage,
          attempt,
          nextDelayMs: delayMs,
          eventId: dto.eventId,
          transactionId: dto.transactionId,
          error: serializeError(err),
        });
      },
    });
  }

  private parse(raw: string):
    | { ok: true; dto: TransferMoneyDto }
    | {
        ok: false;
        reason: DlqReason;
        detail: string;
        partial?: Partial<TransferMoneyDto>;
      } {
    let json: unknown;
    try {
      json = JSON.parse(raw);
    } catch {
      return {
        ok: false,
        reason: 'MALFORMED_JSON',
        detail: 'Message value is not valid JSON',
      };
    }
    if (typeof json !== 'object' || json === null || Array.isArray(json)) {
      return {
        ok: false,
        reason: 'INVALID_PAYLOAD',
        detail: 'Message value is not a JSON object',
      };
    }
    const dto = Object.assign(new TransferMoneyDto(), json);
    const errors = validateSync(dto, { forbidUnknownValues: false });
    if (errors.length > 0) {
      const detail = errors
        .flatMap((e) => Object.values(e.constraints ?? {}))
        .join('; ');
      return { ok: false, reason: 'INVALID_PAYLOAD', detail, partial: dto };
    }
    return { ok: true, dto };
  }

  private async sendToDlq(
    msg: KafkaMessageContext,
    reason: DlqReason,
    err: unknown,
    attempts: number,
    dto?: Partial<TransferMoneyDto>,
  ) {
    const cause = err instanceof RetryExhaustedError ? err.cause : err;
    const envelope: DlqMessage = {
      eventId: typeof dto?.eventId === 'string' ? dto.eventId : null,
      transactionId:
        typeof dto?.transactionId === 'string' ? dto.transactionId : null,
      reason,
      error: {
        name: cause instanceof Error ? cause.name : 'Error',
        message: cause instanceof Error ? cause.message : String(cause),
      },
      attempts,
      source: {
        topic: msg.topic,
        partition: msg.partition,
        offset: msg.offset,
      },
      payload: msg.value,
      service: this.config.serviceName,
      failedAt: new Date().toISOString(),
    };
    const key =
      envelope.eventId ?? `${msg.topic}-${msg.partition}-${msg.offset}`;
    await this.producer.send(TOPICS.DLQ, key, envelope);
    this.metrics.dlqPublished.inc({ reason });
  }
}

function attemptsOf(err: unknown): number {
  return err instanceof RetryExhaustedError ? err.attempts : 1;
}
