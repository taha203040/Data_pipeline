import {
  Global,
  Inject,
  Injectable,
  Module,
  OnApplicationShutdown,
} from '@nestjs/common';
import Redis from 'ioredis';
import { AppLogger, serializeError } from '../common/logger/app-logger.service';
import { APP_CONFIG, type AppConfig } from '../config/app.config';
import { REDIS_CLIENT } from './redis.constants';

@Injectable()
class RedisShutdown implements OnApplicationShutdown {
  constructor(@Inject(REDIS_CLIENT) private readonly redis: Redis) {}
  async onApplicationShutdown() {
    await this.redis.quit().catch(() => this.redis.disconnect());
  }
}

@Global()
@Module({
  providers: [
    {
      provide: REDIS_CLIENT,
      inject: [APP_CONFIG, AppLogger],
      useFactory: (config: AppConfig, logger: AppLogger) => {
        const client = new Redis({
          host: config.redis.host,
          port: config.redis.port,
          password: config.redis.password,
          maxRetriesPerRequest: 3,
          retryStrategy: (times) => Math.min(times * 200, 2000),
        });
        client.on('connect', () => logger.info('Redis connected'));
        client.on('close', () => logger.warn('Redis connection closed'));
        // Without an 'error' listener ioredis spams "Unhandled error event" on every reconnect attempt.
        client.on('error', (err) =>
          logger.error('Redis error', { error: serializeError(err) }),
        );
        return client;
      },
    },
    RedisShutdown,
  ],
  exports: [REDIS_CLIENT],
})
export class RedisModule {}
