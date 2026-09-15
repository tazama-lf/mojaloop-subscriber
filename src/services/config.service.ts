// SPDX-License-Identifier: Apache-2.0
import type { Configuration } from '../interfaces/config.interface';

/**
 * Typed configuration, resolved once from the environment at boot.
 *
 * Every read goes through this module - no scattered `process.env` reads
 * elsewhere. A missing or malformed required value throws here, at startup,
 * rather than surfacing at first use.
 */

const DEFAULT_PORT = 3001;
const MIN_PORT = 1;
const MAX_PORT = 65_535;
const DEFAULT_PPA_TIMEOUT_MS = 2000;
const DEFAULT_PPA_MAX_RETRIES = 3;
const DEFAULT_PPA_RETRY_BASE_MS = 1000;
/** Per-partition here (`PpaCircuitBreaker`), unlike the PII breaker's process-wide scope, though the two happen to share the same default value. */
const DEFAULT_PPA_CIRCUIT_BREAKER_THRESHOLD = 5;
const DEFAULT_PPA_REPROBE_INTERVAL_MS = 10_000;
/** Mirrors the PPA defaults for consistency; independently configurable, not the same field. */
const DEFAULT_PII_MAX_RETRIES = 3;
const DEFAULT_PII_RETRY_BASE_MS = 1000;
const DEFAULT_PII_CIRCUIT_BREAKER_THRESHOLD = 5;
const DEFAULT_PII_REPROBE_INTERVAL_MS = 10_000;
/** Mirrors the PII defaults above - the key store is a second, independent local-dependency-outage domain (qa-review-findings.md F-01). */
const DEFAULT_JWS_MAX_RETRIES = 3;
const DEFAULT_JWS_RETRY_BASE_MS = 1000;
const DEFAULT_JWS_CIRCUIT_BREAKER_THRESHOLD = 5;
const DEFAULT_JWS_REPROBE_INTERVAL_MS = 10_000;
/** Same cadence as `DEFAULT_JWS_REPROBE_INTERVAL_MS` - no reason for these two independent retries to run at different speeds by default. */
const DEFAULT_JWS_WATCH_RETRY_INTERVAL_MS = 10_000;
/** Long enough to coalesce a realistic multi-file key rotation's filesystem events into one reload; short enough that a genuinely new key is still picked up promptly (qa-review-findings.md F-06). */
const DEFAULT_JWS_RELOAD_DEBOUNCE_MS = 250;
/** Frequent enough for a useful lag signal, infrequent enough not to hammer the broker's admin API. */
const DEFAULT_KAFKA_LAG_POLL_INTERVAL_MS = 10_000;
/** Short, since a slow/unreachable alert destination must never hold up the pipeline it's reporting on - delivery itself is fire-and-forget regardless. */
const DEFAULT_ALERT_WEBHOOK_TIMEOUT_MS = 3000;
const NO_BROKERS = 0;

/** pino's level names. An unrecognised level is a config error, not a silent fallback to `info`. */
const LOG_LEVELS: readonly string[] = ['trace', 'debug', 'info', 'warn', 'error', 'fatal', 'silent'];

export type Environment = Record<string, string | undefined>;

const read = (env: Environment, name: string): string | undefined => {
  const value = env[name];
  return value === undefined || value.trim() === '' ? undefined : value.trim();
};

const readRequiredString = (env: Environment, name: string): string => {
  const value = read(env, name);
  if (value === undefined) {
    throw new Error(`Required environment variable ${name} is not set`);
  }
  return value;
};

const readString = (env: Environment, name: string, fallback: string): string => read(env, name) ?? fallback;

const readNumber = (env: Environment, name: string, fallback: number): number => {
  const raw = read(env, name);
  if (raw === undefined) return fallback;

  const value = Number(raw);
  if (!Number.isFinite(value)) {
    throw new Error(`Environment variable ${name} must be a number, got "${raw}"`);
  }
  return value;
};

/**
 * Only the two spellings mean what they say; anything else is a typo we refuse
 * to interpret. Reading an unrecognised value as `false` is how a flag meant to
 * enable ingestion silently disables it.
 */
const readBoolean = (env: Environment, name: string, fallback: boolean): boolean => {
  const raw = read(env, name)?.toLowerCase();
  if (raw === undefined) return fallback;
  if (raw !== 'true' && raw !== 'false') {
    throw new Error(`Environment variable ${name} must be "true" or "false", got "${raw}"`);
  }
  return raw === 'true';
};

const readPort = (env: Environment): number => {
  const port = readNumber(env, 'PORT', DEFAULT_PORT);
  if (!Number.isInteger(port) || port < MIN_PORT || port > MAX_PORT) {
    throw new Error(`Environment variable PORT must be an integer between ${MIN_PORT} and ${MAX_PORT}, got "${String(port)}"`);
  }
  return port;
};

const readLogLevel = (env: Environment): string => {
  const level = readString(env, 'LOG_LEVEL', 'info').toLowerCase();
  if (!LOG_LEVELS.includes(level)) {
    throw new Error(`Environment variable LOG_LEVEL must be one of ${LOG_LEVELS.join(', ')}, got "${level}"`);
  }
  return level;
};

const readBrokers = (env: Environment, required: boolean): string[] => {
  const raw = required ? readRequiredString(env, 'KAFKA_BROKERS') : readString(env, 'KAFKA_BROKERS', 'localhost:9092');
  const brokers = raw
    .split(',')
    .map((broker) => broker.trim())
    .filter(Boolean);

  if (brokers.length === NO_BROKERS) {
    throw new Error('Environment variable KAFKA_BROKERS must list at least one broker');
  }
  return brokers;
};

/** Kafka settings are required only when the consumer is enabled - defaulting a broker list or group id while ingestion is live would substitute a guess for a value that must be issued deliberately. */
const loadKafka = (env: Environment): Configuration['kafka'] => {
  const enabled = readBoolean(env, 'KAFKA_ENABLED', false);

  return {
    enabled,
    brokers: readBrokers(env, enabled),
    clientId: readString(env, 'KAFKA_CLIENT_ID', 'cch-mla'),
    groupId: enabled ? readRequiredString(env, 'KAFKA_GROUP_ID') : readString(env, 'KAFKA_GROUP_ID', 'cch-mla-ingestion'),
    fromBeginning: readBoolean(env, 'KAFKA_FROM_BEGINNING', false),
    auditTopic: enabled ? readRequiredString(env, 'KAFKA_AUDIT_TOPIC') : readString(env, 'KAFKA_AUDIT_TOPIC', 'topic-event-audit'),
    lagPollIntervalMs: readNumber(env, 'KAFKA_LAG_POLL_INTERVAL_MS', DEFAULT_KAFKA_LAG_POLL_INTERVAL_MS),
  };
};

/**
 * `baseUrl` and the three cert paths carry no default (qa-review-findings.md
 * F-03) - an mTLS identity and address are security-relevant (N6,
 * engineering-rules.md §8: "never default a security-relevant setting").
 * The repo's own local-harness values live in `.env.template`
 * (`npm run certs:generate`), not here.
 */
const loadPpa = (env: Environment): Configuration['ppa'] => {
  const baseUrl = readRequiredString(env, 'PPA_BASE_URL');
  return {
    baseUrl,
    // qa-review-findings.md F-05: independent of, and defaulting to, baseUrl - see PpaConfig's own comment for why.
    healthBaseUrl: readString(env, 'PPA_HEALTH_BASE_URL', baseUrl),
    timeoutMs: readNumber(env, 'PPA_TIMEOUT_MS', DEFAULT_PPA_TIMEOUT_MS),
    maxRetries: readNumber(env, 'PPA_MAX_RETRIES', DEFAULT_PPA_MAX_RETRIES),
    retryBaseMs: readNumber(env, 'PPA_RETRY_BASE_MS', DEFAULT_PPA_RETRY_BASE_MS),
    circuitBreakerThreshold: readNumber(env, 'PPA_CIRCUIT_BREAKER_THRESHOLD', DEFAULT_PPA_CIRCUIT_BREAKER_THRESHOLD),
    reprobeIntervalMs: readNumber(env, 'PPA_REPROBE_INTERVAL_MS', DEFAULT_PPA_REPROBE_INTERVAL_MS),
    clientCertPath: readRequiredString(env, 'PPA_CLIENT_CERT_PATH'),
    clientKeyPath: readRequiredString(env, 'PPA_CLIENT_KEY_PATH'),
    caCertPath: readRequiredString(env, 'PPA_CA_CERT_PATH'),
  };
};

/**
 * `publicKeyDir` has no default (qa-review-findings.md F-03) - a missing
 * value must not silently fall back to this repo's own local-harness key
 * directory. The retry/breaker fields are F-01's own config - see
 * `JwsConfig`'s own comment for why these are independent of `loadPii`'s
 * fields above despite mirroring their defaults.
 */
const loadJws = (env: Environment): Configuration['jws'] => ({
  publicKeyDir: readRequiredString(env, 'JWS_PUBLIC_KEY_DIR'),
  maxRetries: readNumber(env, 'JWS_MAX_RETRIES', DEFAULT_JWS_MAX_RETRIES),
  retryBaseMs: readNumber(env, 'JWS_RETRY_BASE_MS', DEFAULT_JWS_RETRY_BASE_MS),
  circuitBreakerThreshold: readNumber(env, 'JWS_CIRCUIT_BREAKER_THRESHOLD', DEFAULT_JWS_CIRCUIT_BREAKER_THRESHOLD),
  reprobeIntervalMs: readNumber(env, 'JWS_REPROBE_INTERVAL_MS', DEFAULT_JWS_REPROBE_INTERVAL_MS),
  watchRetryIntervalMs: readNumber(env, 'JWS_WATCH_RETRY_INTERVAL_MS', DEFAULT_JWS_WATCH_RETRY_INTERVAL_MS),
  reloadDebounceMs: readNumber(env, 'JWS_RELOAD_DEBOUNCE_MS', DEFAULT_JWS_RELOAD_DEBOUNCE_MS),
});

/** No default (qa-review-findings.md F-03) - a missing value must not silently fall back to this repo's own local-harness secret. */
const loadPii = (env: Environment): Configuration['pii'] => ({
  secretPath: readRequiredString(env, 'PII_SECRET_PATH'),
  maxRetries: readNumber(env, 'PII_MAX_RETRIES', DEFAULT_PII_MAX_RETRIES),
  retryBaseMs: readNumber(env, 'PII_RETRY_BASE_MS', DEFAULT_PII_RETRY_BASE_MS),
  circuitBreakerThreshold: readNumber(env, 'PII_CIRCUIT_BREAKER_THRESHOLD', DEFAULT_PII_CIRCUIT_BREAKER_THRESHOLD),
  reprobeIntervalMs: readNumber(env, 'PII_REPROBE_INTERVAL_MS', DEFAULT_PII_REPROBE_INTERVAL_MS),
});

/** `webhookUrl` has no default - unset means the metrics-based sink alone is active, a complete and correct configuration, not a degraded one. */
const loadAlert = (env: Environment): Configuration['alert'] => ({
  webhookUrl: read(env, 'ALERT_WEBHOOK_URL'),
  webhookTimeoutMs: readNumber(env, 'ALERT_WEBHOOK_TIMEOUT_MS', DEFAULT_ALERT_WEBHOOK_TIMEOUT_MS),
});

export const loadConfiguration = (env: Environment = process.env): Configuration => ({
  functionName: readString(env, 'FUNCTION_NAME', 'cch-mla'),
  nodeEnv: readString(env, 'NODE_ENV', 'dev'),
  host: readString(env, 'HOST', '0.0.0.0'),
  port: readPort(env),
  logLevel: readLogLevel(env),
  logPretty: readBoolean(env, 'LOG_PRETTY', false),
  kafka: loadKafka(env),
  ppa: loadPpa(env),
  jws: loadJws(env),
  pii: loadPii(env),
  alert: loadAlert(env),
});
