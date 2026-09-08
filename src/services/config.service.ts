// SPDX-License-Identifier: Apache-2.0
import type { Configuration } from '../interfaces/config.interface';

/**
 * Typed configuration, resolved once from the environment at boot.
 *
 * Every read goes through this module - there are no scattered `process.env`
 * reads elsewhere (engineering-rules.md §8). A missing or malformed required
 * value throws here, at startup, rather than surfacing at first use.
 */

const DEFAULT_PORT = 3001;
const MIN_PORT = 1;
const MAX_PORT = 65_535;
/** `plan.md` §8.1 #1's decided default, replacing the scaffolding-era 5000ms placeholder - still not formally agreed with CCH/Paysys (FSD Open Item #1), but this is the default to build against. */
const DEFAULT_PPA_TIMEOUT_MS = 2000;
const DEFAULT_PPA_MAX_RETRIES = 3;
const DEFAULT_PPA_RETRY_BASE_MS = 1000;
/** `plan.md` §8.1 #2's decided default - per-partition here (`PpaCircuitBreaker`), unlike the PII breaker's process-wide scope, though the two happen to mirror the same default value. */
const DEFAULT_PPA_CIRCUIT_BREAKER_THRESHOLD = 5;
const DEFAULT_PPA_REPROBE_INTERVAL_MS = 10_000;
/** `plan.md` §7.1 #1 / §8.1 #2 - mirrors the PPA defaults above, per COMESA's own "for consistency" recommendation. Independently configurable (N6), not the same field. */
const DEFAULT_PII_MAX_RETRIES = 3;
const DEFAULT_PII_RETRY_BASE_MS = 1000;
const DEFAULT_PII_CIRCUIT_BREAKER_THRESHOLD = 5;
const DEFAULT_PII_REPROBE_INTERVAL_MS = 10_000;
/** Phase 6 (`plan.md` §9): frequent enough for a useful lag signal, infrequent enough not to hammer the broker's admin API - matches the PPA/PII reprobe intervals' own magnitude. */
const DEFAULT_KAFKA_LAG_POLL_INTERVAL_MS = 10_000;
/** Phase 6's alert-webhook sink (`AlertConfig`) - short, since a slow/unreachable alert destination must never hold up the pipeline it is reporting on; the delivery itself is fire-and-forget regardless (`clients/alert.client.ts`). */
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

/**
 * The Kafka settings are required only when the consumer is enabled. Defaulting
 * a broker list or a group id while ingestion is live would substitute a guess
 * for a value R-18 says must be issued deliberately; while `KAFKA_ENABLED` is
 * false nothing connects, so the same defaults are harmless local convenience.
 */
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
 * `baseUrl`'s default now matches `tools/ppa-stub`'s own `DEFAULT_MTLS_PORT`
 * (4443) - the placeholder `3002` predates this phase ever building a client
 * that actually connects anywhere, and pointing it at a port nothing listens
 * on would fail every local run for no reason. The three cert paths are
 * MLA's own local-harness mTLS identity, generated via `npm run certs:generate`
 * (`tools/ppa-stub/scripts/generate-certs.sh`) - not a production location,
 * same posture as `JWS_PUBLIC_KEY_DIR`'s and `PII_SECRET_PATH`'s own defaults.
 */
const loadPpa = (env: Environment): Configuration['ppa'] => ({
  baseUrl: readString(env, 'PPA_BASE_URL', 'https://localhost:4443'),
  timeoutMs: readNumber(env, 'PPA_TIMEOUT_MS', DEFAULT_PPA_TIMEOUT_MS),
  maxRetries: readNumber(env, 'PPA_MAX_RETRIES', DEFAULT_PPA_MAX_RETRIES),
  retryBaseMs: readNumber(env, 'PPA_RETRY_BASE_MS', DEFAULT_PPA_RETRY_BASE_MS),
  circuitBreakerThreshold: readNumber(env, 'PPA_CIRCUIT_BREAKER_THRESHOLD', DEFAULT_PPA_CIRCUIT_BREAKER_THRESHOLD),
  reprobeIntervalMs: readNumber(env, 'PPA_REPROBE_INTERVAL_MS', DEFAULT_PPA_REPROBE_INTERVAL_MS),
  clientCertPath: readString(env, 'PPA_CLIENT_CERT_PATH', 'tools/ppa-stub/certs/client.crt'),
  clientKeyPath: readString(env, 'PPA_CLIENT_KEY_PATH', 'tools/ppa-stub/certs/client.key'),
  caCertPath: readString(env, 'PPA_CA_CERT_PATH', 'tools/ppa-stub/certs/ca.crt'),
});

/** US-MLA-05: no default that silently points at a real secret path - `tools/dfsp-keys/store` is this repo's own local-harness directory, not a production location. */
const loadJws = (env: Environment): Configuration['jws'] => ({
  publicKeyDir: readString(env, 'JWS_PUBLIC_KEY_DIR', 'tools/dfsp-keys/store'),
});

/**
 * US-PII-02: no default that silently points at a real production secret -
 * `tools/pii-secret/generated/local.secret` is this repo's own local-harness
 * file, not a production location. The retry/breaker fields are gate item
 * #1's own config (`plan.md` §7.1 #1) - see `PiiConfig`'s own comment for why
 * these are independent of `loadPpa`'s fields above despite mirroring their
 * defaults.
 */
const loadPii = (env: Environment): Configuration['pii'] => ({
  secretPath: readString(env, 'PII_SECRET_PATH', 'tools/pii-secret/generated/local.secret'),
  maxRetries: readNumber(env, 'PII_MAX_RETRIES', DEFAULT_PII_MAX_RETRIES),
  retryBaseMs: readNumber(env, 'PII_RETRY_BASE_MS', DEFAULT_PII_RETRY_BASE_MS),
  circuitBreakerThreshold: readNumber(env, 'PII_CIRCUIT_BREAKER_THRESHOLD', DEFAULT_PII_CIRCUIT_BREAKER_THRESHOLD),
  reprobeIntervalMs: readNumber(env, 'PII_REPROBE_INTERVAL_MS', DEFAULT_PII_REPROBE_INTERVAL_MS),
});

/**
 * `webhookUrl` has no default, deliberately (`AlertConfig`'s own comment) -
 * unset means the metrics-based sink alone is active, which is a complete
 * and correct configuration, not a degraded one. `read`, not
 * `readRequiredString`: an unset webhook is the expected default, not a
 * missing required value.
 */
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
