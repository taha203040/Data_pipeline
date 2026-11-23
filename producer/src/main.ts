import { ValidationPipe } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { AppLogger } from './common/logger/app-logger.service';
import { APP_CONFIG, type AppConfig } from './config/app.config';

async function bootstrap() {
  const app = await NestFactory.create(AppModule, { bufferLogs: true });
  const logger = app.get(AppLogger);
  const config = app.get<AppConfig>(APP_CONFIG);
  app.useLogger(logger);
  // Rejects malformed bodies with 400 and strips unknown fields (e.g. a client-supplied eventId).
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));
  app.enableShutdownHooks();
  await app.listen(config.port);
  logger.info('Producer service started', {
    port: config.port,
    brokers: config.kafka.brokers,
  });
}

bootstrap().catch((err: unknown) => {
  console.error(
    JSON.stringify({
      level: 'fatal',
      msg: 'Failed to start producer',
      error: String(err instanceof Error ? err.stack : err),
    }),
  );
  process.exit(1);
});
