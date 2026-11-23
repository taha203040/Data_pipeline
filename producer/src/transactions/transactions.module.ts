import { Module } from '@nestjs/common';
import { TransactionStateConsumer } from './transaction-state.consumer';
import { TransactionsController } from './transactions.controller';
import { TransactionsService } from './transactions.service';

@Module({
  controllers: [TransactionsController],
  providers: [TransactionsService, TransactionStateConsumer],
})
export class TransactionsModule {}
