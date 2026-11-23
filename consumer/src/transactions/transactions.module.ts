import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { FraudDetectionModule } from '../fraud-detection/fraud-detection.module';
import { IdempotencyModule } from '../idempotency/idempotency.module';
import { DlqConsumer } from './consumers/dlq.consumer';
import { TransactionConsumer } from './consumers/transaction.consumer';
import { ProcessedEvent } from './entities/processed-event.entity';
import { User } from './entities/user.entity';
import { TransactionProcessor } from './transaction.processor';
import { TransferService } from './transfer.service';

@Module({
  imports: [
    TypeOrmModule.forFeature([User, ProcessedEvent]),
    FraudDetectionModule,
    IdempotencyModule,
  ],
  providers: [
    TransferService,
    TransactionProcessor,
    TransactionConsumer,
    DlqConsumer,
  ],
})
export class TransactionsModule {}
