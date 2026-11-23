import { Injectable } from '@nestjs/common';
import { randomUUID } from 'crypto';
import { TOPICS } from '../common/constants';
import { AppLogger, serializeError } from '../common/logger/app-logger.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { MetricsService } from '../monitoring/metrics.service';
import { CreateTransactionDto } from './dto/create-transaction.dto';
import { TransactionRequestedEvent } from './transaction-requested.event';

@Injectable()
export class TransactionsService {
  constructor(
    private readonly producer: KafkaProducerService,
    private readonly metrics: MetricsService,
    private readonly logger: AppLogger,
  ) {}

  async request(dto: CreateTransactionDto) {
    const event: TransactionRequestedEvent = {
      transactionId: randomUUID(),
      eventId: randomUUID(),
      userId: dto.userId,
      receiverId: dto.receiverId,
      amount: dto.amount,
      createdAt: new Date().toISOString(),
    };
    try {
      await this.producer.send(
        TOPICS.TRANSACTION_REQUESTED,
        event.transactionId,
        event,
      );
    } catch (err) {
      this.metrics.transactionsRequested.inc({ result: 'publish_failed' });
      this.logger.error('Could not publish transaction.requested', {
        transactionId: event.transactionId,
        error: serializeError(err),
      });
      throw err;
    }
    this.metrics.transactionsRequested.inc({ result: 'accepted' });
    this.logger.info('Transaction requested', {
      transactionId: event.transactionId,
      eventId: event.eventId,
    });
    return {
      transactionId: event.transactionId,
      eventId: event.eventId,
      status: 'pending' as const,
      message: 'Transaction submitted for processing',
    };
  }
}
