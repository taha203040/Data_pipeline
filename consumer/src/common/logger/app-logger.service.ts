import { Inject, Injectable, LoggerService } from '@nestjs/common';
import { APP_CONFIG, type AppConfig } from '../../config/app.config';

type Level = 'debug' | 'info' | 'warn' | 'error';
const ORDER: Record<Level, number> = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
};

export type LogFields = Record<string, unknown>;

/** Turn an unknown thrown value into something JSON-serialisable. */
export function serializeError(err: unknown): LogFields {
  if (err instanceof Error) {
    const cause = (err as Error & { cause?: unknown }).cause;
    return {
      name: err.name,
      message: err.message,
      stack: err.stack,
      ...(cause !== undefined ? { cause: serializeError(cause) } : {}),
    };
  }
  return { message: String(err) };
}

/**
 * Structured logger. One JSON object per line (easy to ship to Loki/ELK) with
 * a level, timestamp, service name and arbitrary context fields such as
 * eventId / transactionId. Also implements Nest's LoggerService so framework
 * logs go through the same pipe.
 *
 * The previous logger printed only the message and silently dropped every
 * extra argument, which meant errors were logged without any detail.
 */
@Injectable()
export class AppLogger implements LoggerService {
  constructor(@Inject(APP_CONFIG) private readonly config: AppConfig) {}

  debug(message: string, fields?: LogFields) {
    this.write('debug', message, fields);
  }
  info(message: string, fields?: LogFields) {
    this.write('info', message, fields);
  }
  warn(message: string, fields?: LogFields) {
    this.write('warn', message, fields);
  }
  error(message: string, fields?: LogFields) {
    this.write('error', message, fields);
  }

  /** Return a logger that stamps every line with fixed fields (e.g. eventId). */
  child(base: LogFields) {
    // eslint-disable-next-line @typescript-eslint/no-this-alias
    const parent = this;
    return {
      debug: (m: string, f?: LogFields) => parent.debug(m, { ...base, ...f }),
      info: (m: string, f?: LogFields) => parent.info(m, { ...base, ...f }),
      warn: (m: string, f?: LogFields) => parent.warn(m, { ...base, ...f }),
      error: (m: string, f?: LogFields) => parent.error(m, { ...base, ...f }),
    };
  }

  // --- Nest LoggerService adapter -------------------------------------------
  log(message: unknown, ...rest: unknown[]) {
    this.nest('info', message, rest);
  }
  verbose(message: unknown, ...rest: unknown[]) {
    this.nest('debug', message, rest);
  }
  fatal(message: unknown, ...rest: unknown[]) {
    this.nest('error', message, rest);
  }
  private nest(level: Level, message: unknown, rest: unknown[]) {
    const last = rest[rest.length - 1];
    const context = typeof last === 'string' ? last : undefined;
    this.write(
      level,
      typeof message === 'string' ? message : JSON.stringify(message),
      { context },
    );
  }

  private write(level: Level, message: string, fields: LogFields = {}) {
    if (ORDER[level] < ORDER[this.config.log.level]) return;
    const entry = {
      ts: new Date().toISOString(),
      level,
      service: this.config.serviceName,
      msg: message,
      ...fields,
    };
    const stream = level === 'error' ? process.stderr : process.stdout;
    if (this.config.log.format === 'pretty') {
      const { ts, level: l, service, msg, ...rest } = entry;
      const extra = Object.keys(rest).length ? ' ' + JSON.stringify(rest) : '';
      stream.write(
        `${ts} ${l.toUpperCase().padEnd(5)} [${service}] ${msg}${extra}\n`,
      );
    } else {
      stream.write(JSON.stringify(entry) + '\n');
    }
  }
}
