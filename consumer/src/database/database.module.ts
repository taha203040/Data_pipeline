import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { APP_CONFIG, type AppConfig } from '../config/app.config';
import { ProcessedEvent } from '../transactions/entities/processed-event.entity';
import { User } from '../transactions/entities/user.entity';

@Module({
  imports: [
    TypeOrmModule.forRootAsync({
      inject: [APP_CONFIG],
      useFactory: (config: AppConfig) => ({
        type: 'postgres' as const,
        host: config.postgres.host,
        port: config.postgres.port,
        username: config.postgres.username,
        password: config.postgres.password,
        database: config.postgres.database,
        // ProcessedEvent was missing from the original entity list, so its table was never created.
        entities: [User, ProcessedEvent],
        synchronize: config.postgres.synchronize,
        retryAttempts: 10,
        retryDelay: 2000,
      }),
    }),
  ],
})
export class DatabaseModule {}
