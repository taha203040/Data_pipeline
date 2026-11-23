import { Global, Module } from '@nestjs/common';
import { APP_INTERCEPTOR } from '@nestjs/core';
import { HealthService } from './health.service';
import { HttpMetricsInterceptor } from './http-metrics.interceptor';
import { KafkaLagCollector } from './kafka-lag.collector';
import { MetricsService } from './metrics.service';
import { MonitoringController } from './monitoring.controller';

@Global()
@Module({
  controllers: [MonitoringController],
  providers: [
    MetricsService,
    HealthService,
    KafkaLagCollector,
    { provide: APP_INTERCEPTOR, useClass: HttpMetricsInterceptor },
  ],
  exports: [MetricsService],
})
export class MonitoringModule {}
