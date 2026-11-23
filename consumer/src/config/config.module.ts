import { Global, Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { APP_CONFIG, loadConfig } from './app.config';

/**
 * Loads `.env` (through @nestjs/config, which the original code imported but
 * never initialised, so the .env file was silently ignored) and exposes the
 * validated AppConfig under the APP_CONFIG token.
 */
@Global()
@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true })],
  providers: [
    {
      provide: APP_CONFIG,
      inject: [ConfigService],
      // ConfigService is injected only to guarantee .env is loaded first.
      useFactory: () => loadConfig(process.env),
    },
  ],
  exports: [APP_CONFIG],
})
export class AppConfigModule {}
