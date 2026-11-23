import {
  CallHandler,
  ExecutionContext,
  HttpException,
  Injectable,
  NestInterceptor,
} from '@nestjs/common';
import type { Request, Response } from 'express';
import { Observable, tap } from 'rxjs';
import { MetricsService } from './metrics.service';

/** Records http_requests_total and http_request_duration_seconds for every route except /metrics. */
@Injectable()
export class HttpMetricsInterceptor implements NestInterceptor {
  constructor(private readonly metrics: MetricsService) {}

  intercept(context: ExecutionContext, next: CallHandler): Observable<unknown> {
    if (context.getType() !== 'http') return next.handle();
    const http = context.switchToHttp();
    const req = http.getRequest<Request>();
    const res = http.getResponse<Response>();
    const stop = this.metrics.startTimer();

    const record = (status: number) => {
      // Route pattern (e.g. /transactions/:id), never the raw URL, to keep label cardinality bounded.
      const route =
        (req.route as { path?: string } | undefined)?.path ?? 'unmatched';
      if (route === '/metrics') return;
      const labels = { method: req.method, route, status: String(status) };
      this.metrics.httpRequests.inc(labels);
      this.metrics.httpDuration.observe(labels, stop());
    };

    return next.handle().pipe(
      tap({
        next: () => record(res.statusCode),
        error: (err: unknown) =>
          record(err instanceof HttpException ? err.getStatus() : 500),
      }),
    );
  }
}
