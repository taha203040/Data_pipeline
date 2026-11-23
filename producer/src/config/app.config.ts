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
    lagRefreshMs: number;
  };
}

export const APP_CONFIG = 'APP_CONFIG';
type Env = Record<string, string | undefined>;

const str = (env: Env, key: string, fallback: string) =>
  env[key] === undefined || env[key] === '' ? fallback : (env[key] as string);

function int(env: Env, key: string, fallback: number): number {
  const raw = env[key];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isFinite(n))
    throw new Error(`Invalid configuration: ${key}="${raw}" is not a number`);
  return n;
}

export function loadConfig(env: Env = process.env): AppConfig {
  const nodeEnv = str(env, 'NODE_ENV', 'development');
  const level = str(env, 'LOG_LEVEL', 'info');
  const format = str(
    env,
    'LOG_FORMAT',
    nodeEnv === 'production' ? 'json' : 'pretty',
  );
  if (!['debug', 'info', 'warn', 'error'].includes(level))
    throw new Error(`Invalid configuration: LOG_LEVEL="${level}"`);
  if (!['json', 'pretty'].includes(format))
    throw new Error(`Invalid configuration: LOG_FORMAT="${format}"`);
  const brokers = str(env, 'KAFKA_BROKERS', 'localhost:9092')
    .split(',')
    .map((b) => b.trim())
    .filter(Boolean);
  if (brokers.length === 0)
    throw new Error('Invalid configuration: KAFKA_BROKERS is empty');
  return {
    serviceName: str(env, 'SERVICE_NAME', 'producer-service'),
    nodeEnv,
    port: int(env, 'PORT', 4000),
    log: {
      level: level as AppConfig['log']['level'],
      format: format as AppConfig['log']['format'],
    },
    kafka: {
      brokers,
      clientId: str(env, 'KAFKA_CLIENT_ID', 'producer-service'),
      groupId: str(env, 'KAFKA_GROUP_ID', 'transaction-state-group'),
      lagRefreshMs: int(env, 'KAFKA_LAG_REFRESH_MS', 15_000),
    },
  };
}
