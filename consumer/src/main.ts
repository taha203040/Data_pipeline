import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { AppLogger } from './common/logger/app-logger.service';
import { APP_CONFIG, type AppConfig } from './config/app.config';

async function bootstrap() {
  const app = await NestFactory.create(AppModule, { bufferLogs: true });
  const logger = app.get(AppLogger);
  const config = app.get<AppConfig>(APP_CONFIG);

  app.useLogger(logger);
  // Lets Nest call onApplicationShutdown (disconnect Kafka/Redis) on SIGTERM/SIGINT.
  app.enableShutdownHooks();

  await app.listen(config.port);
  logger.info('Consumer service started', {
    port: config.port,
    brokers: config.kafka.brokers,
  });
}

bootstrap().catch((err: unknown) => {
  console.error(
    JSON.stringify({
      level: 'fatal',
      msg: 'Failed to start consumer',
      error: String(err instanceof Error ? err.stack : err),
    }),
  );
  process.exit(1);
});
