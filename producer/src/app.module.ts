import { Module } from '@nestjs/common';
import { LoggerModule } from './common/logger/logger.module';
import { AppConfigModule } from './config/config.module';
import { KafkaModule } from './kafka/kafka.module';
import { MonitoringModule } from './monitoring/monitoring.module';
import { TransactionsModule } from './transactions/transactions.module';

@Module({
  imports: [
    AppConfigModule,
    LoggerModule,
    MonitoringModule,
    KafkaModule,
    TransactionsModule,
  ],
})
export class AppModule {}
