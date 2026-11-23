/**
 * Typed, validated configuration. Everything that used to be hard-coded
 * (broker list, DB credentials, retry policy, fraud thresholds) lives here and
 * is read from the environment exactly once at startup.
 */
export interface AppConfig {
  serviceName: string;
  nodeEnv: string;
  port: number;
  log: {
    level: 'debug' | 'info' | 'warn' | 'error';
    format: 'json' | 'pretty';
  };
  kafka: {
    brokers: string[];
    clientId: string;
    groupId: string;
    dlqGroupId: string;
    lagRefreshMs: number;
  };
  postgres: {
    host: string;
    port: number;
    database: string;
    username: string;
    password: string;
    synchronize: boolean;
  };
  redis: { host: string; port: number; password?: string };
  retry: { retries: number; minMs: number; maxMs: number };
  fraud: { rateLimit: number; rateWindowSeconds: number; maxAmount: number };
}

export const APP_CONFIG = 'APP_CONFIG';

type Env = Record<string, string | undefined>;

function int(env: Env, key: string, fallback: number): number {
  const raw = env[key];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isFinite(n)) {
    throw new Error(`Invalid configuration: ${key}="${raw}" is not a number`);
  }
  return n;
}

function str(env: Env, key: string, fallback: string): string {
  const raw = env[key];
  return raw === undefined || raw === '' ? fallback : raw;
}

export function loadConfig(env: Env = process.env): AppConfig {
  const nodeEnv = str(env, 'NODE_ENV', 'development');
  const level = str(env, 'LOG_LEVEL', 'info');
  const format = str(
    env,
    'LOG_FORMAT',
    nodeEnv === 'production' ? 'json' : 'pretty',
  );

  if (!['debug', 'info', 'warn', 'error'].includes(level)) {
    throw new Error(`Invalid configuration: LOG_LEVEL="${level}"`);
  }
  if (!['json', 'pretty'].includes(format)) {
    throw new Error(`Invalid configuration: LOG_FORMAT="${format}"`);
  }

  const cfg: AppConfig = {
    serviceName: str(env, 'SERVICE_NAME', 'consumer-service'),
    nodeEnv,
    port: int(env, 'PORT', 3100),
    log: {
      level: level as AppConfig['log']['level'],
      format: format as AppConfig['log']['format'],
    },
    kafka: {
      brokers: str(env, 'KAFKA_BROKERS', 'localhost:9092')
        .split(',')
        .map((b) => b.trim())
        .filter(Boolean),
      clientId: str(env, 'KAFKA_CLIENT_ID', 'consumer-service'),
      groupId: str(env, 'KAFKA_GROUP_ID', 'transaction-group'),
      dlqGroupId: str(env, 'KAFKA_DLQ_GROUP_ID', 'dlq-group'),
      lagRefreshMs: int(env, 'KAFKA_LAG_REFRESH_MS', 15_000),
    },
    postgres: {
      host: str(env, 'POSTGRES_HOST', 'localhost'),
      port: int(env, 'POSTGRES_PORT', 5432),
      database: str(env, 'POSTGRES_DB', 'tesst'),
      username: str(env, 'POSTGRES_USER', 'postgres'),
      password: str(env, 'POSTGRES_PASSWORD', 'postgres'),
      synchronize:
        str(
          env,
          'POSTGRES_SYNCHRONIZE',
          nodeEnv === 'production' ? 'false' : 'true',
        ) === 'true',
    },
    redis: {
      host: str(env, 'REDIS_HOST', 'localhost'),
      port: int(env, 'REDIS_PORT', 6379),
      password: env.REDIS_PASSWORD || undefined,
    },
    retry: {
      retries: int(env, 'RETRIES', 3),
      minMs: int(env, 'RETRY_MIN_MS', 1000),
      maxMs: int(env, 'RETRY_MAX_MS', 5000),
    },
    fraud: {
      rateLimit: int(env, 'FRAUD_RATE_LIMIT', 5),
      rateWindowSeconds: int(env, 'FRAUD_RATE_WINDOW_SECONDS', 60),
      maxAmount: int(env, 'FRAUD_MAX_AMOUNT', 10_000),
    },
  };

  if (cfg.kafka.brokers.length === 0)
    throw new Error('Invalid configuration: KAFKA_BROKERS is empty');
  if (cfg.retry.retries < 0)
    throw new Error('Invalid configuration: RETRIES must be >= 0');
  return cfg;
}
