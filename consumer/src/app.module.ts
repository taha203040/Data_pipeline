import { Module } from '@nestjs/common';
import { LoggerModule } from './common/logger/logger.module';
import { AppConfigModule } from './config/config.module';
import { DatabaseModule } from './database/database.module';
import { KafkaModule } from './kafka/kafka.module';
import { MonitoringModule } from './monitoring/monitoring.module';
import { RedisModule } from './redis/redis.module';
import { TransactionsModule } from './transactions/transactions.module';

@Module({
  imports: [
    // infrastructure
    AppConfigModule,
    LoggerModule,
    MonitoringModule,
    DatabaseModule,
    RedisModule,
    KafkaModule,
    // domain
    TransactionsModule,
  ],
})
export class AppModule {}
