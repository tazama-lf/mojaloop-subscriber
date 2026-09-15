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
/** kafkajs's own default, made explicit rather than left implicit (qa-review-findings.md F-07) - `loadConfiguration` validates the retry settings above against this value. */
const DEFAULT_KAFKA_SESSION_TIMEOUT_MS = 30_000;
/**
 * kafkajs's own default is 1 (qa-review-findings.md F-08). The remediation
 * doc's own suggested default cited "the scenario library's own 3-partition
 * topic" - checked against `docker-compose.dev.yml` and
 * `tools/scenario-library/harness.ts`'s own `PARTITIONS` constant while
 * building this, and the real local harness topic is provisioned at 12
 * partitions (deliberately: the highest `partitionID` across the 500-record
 * export, plus one), not 3. 12 is used here instead, so this default
 * actually delivers full concurrency against the harness it is meant to
 * match, without CCH's real production value (N6) yet known.
 */
const DEFAULT_KAFKA_PARTITIONS_CONSUMED_CONCURRENTLY = 12;
/** Short, since a slow/unreachable alert destination must never hold up the pipeline it's reporting on - delivery itself is fire-and-forget regardless. */
const DEFAULT_ALERT_WEBHOOK_TIMEOUT_MS = 3000;
const NO_BROKERS = 0;

/**
 * Bounds for `readNumber` (qa-review-findings.md F-07: every numeric setting
 * used to accept any finite number, including 0, negative, and
 * session-timeout-exceeding values - `PPA_TIMEOUT_MS=0` aborted every
 * delivery immediately, `*_REPROBE_INTERVAL_MS=0` tight-looped a `setTimeout`
 * reprobe against a live dependency, `PPA_MAX_RETRIES=-1` silently disabled
 * retries). One bound object per *kind* of setting, reused across the
 * PPA/PII/JWS domains that each carry their own independently-configured
 * instance of it, since the reasoning is identical across the three.
 */
interface NumberBounds {
  readonly min: number;
  readonly max: number;
  readonly integer?: boolean;
}

/** Retries after the initial attempt, before an event is parked. 0 is legitimate ("park immediately"); above 10 the exponential ceiling sums below stop being a bounded burst in any practical sense. */
const RETRY_COUNT_BOUNDS: NumberBounds = { min: 0, max: 10, integer: true };
/** The exponential backoff's base unit, before jitter. */
const RETRY_BASE_MS_BOUNDS: NumberBounds = { min: 10, max: 30_000, integer: true };
/** Consecutive failures before a breaker trips. 0 would trip on the first failure, making the "retry before parking" stage unreachable; above 1000 a breaker effectively never trips. */
const CIRCUIT_BREAKER_THRESHOLD_BOUNDS: NumberBounds = { min: 1, max: 1_000, integer: true };
/** Any interval that re-arms itself on a timer (a reprobe tick, a lag poll, a debounce, a watch-retry) - 0 or near-0 is a tight loop against a live dependency; above an hour the setting stops doing anything a human chose it to. */
const INTERVAL_MS_BOUNDS: NumberBounds = { min: 100, max: 3_600_000, integer: true };
/** Below 100ms nothing completes a real TLS handshake; above 60s the burst-ceiling arithmetic in `assertRetryBurstsFitSessionTimeout` stops being a sane thing to ask a consumer to block on. */
const PPA_TIMEOUT_MS_BOUNDS: NumberBounds = { min: 100, max: 60_000, integer: true };
const ALERT_WEBHOOK_TIMEOUT_MS_BOUNDS: NumberBounds = { min: 100, max: 30_000, integer: true };
/** kafkajs's own runner heartbeats between messages, not during one - a session timeout below a few seconds risks spurious rebalances even with no blocking burst in play at all. */
const KAFKA_SESSION_TIMEOUT_MS_BOUNDS: NumberBounds = { min: 6_000, max: 3_600_000, integer: true };
/** qa-review-findings.md F-08's own remediation: "integer, 1...64" - 1 is kafkajs's own current (undesirable) default, kept reachable rather than disallowed; 64 is far past any partition count this topic is realistically provisioned with. */
const KAFKA_PARTITIONS_CONSUMED_CONCURRENTLY_BOUNDS: NumberBounds = { min: 1, max: 64, integer: true };
/** `retryBaseMs * 2^n` growth - see `retry-backoff.service.ts`'s own `EXPONENT_BASE`, mirrored here rather than imported so this module stays free of any dependency beyond pure config arithmetic. */
const RETRY_EXPONENT_BASE = 2;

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

/** `bounds` is optional only so a caller with no realistic bound (there is none left, after F-07) is not forced to invent one - every call site below passes one. */
const readNumber = (env: Environment, name: string, fallback: number, bounds?: NumberBounds): number => {
  const raw = read(env, name);
  if (raw === undefined) return fallback;

  const value = Number(raw);
  if (!Number.isFinite(value)) {
    throw new Error(`Environment variable ${name} must be a number, got "${raw}"`);
  }
  if (bounds !== undefined) {
    const outOfRange = value < bounds.min || value > bounds.max;
    const notInteger = bounds.integer === true && !Number.isInteger(value);
    if (outOfRange || notInteger) {
      const kind = bounds.integer === true ? 'an integer ' : '';
      throw new Error(`Environment variable ${name} must be ${kind}between ${String(bounds.min)} and ${String(bounds.max)}, got "${raw}"`);
    }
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

const readPort = (env: Environment): number => readNumber(env, 'PORT', DEFAULT_PORT, { min: MIN_PORT, max: MAX_PORT, integer: true });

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
    lagPollIntervalMs: readNumber(env, 'KAFKA_LAG_POLL_INTERVAL_MS', DEFAULT_KAFKA_LAG_POLL_INTERVAL_MS, INTERVAL_MS_BOUNDS),
    sessionTimeoutMs: readNumber(env, 'KAFKA_SESSION_TIMEOUT_MS', DEFAULT_KAFKA_SESSION_TIMEOUT_MS, KAFKA_SESSION_TIMEOUT_MS_BOUNDS),
    partitionsConsumedConcurrently: readNumber(
      env,
      'KAFKA_PARTITIONS_CONSUMED_CONCURRENTLY',
      DEFAULT_KAFKA_PARTITIONS_CONSUMED_CONCURRENTLY,
      KAFKA_PARTITIONS_CONSUMED_CONCURRENTLY_BOUNDS,
    ),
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
    timeoutMs: readNumber(env, 'PPA_TIMEOUT_MS', DEFAULT_PPA_TIMEOUT_MS, PPA_TIMEOUT_MS_BOUNDS),
    maxRetries: readNumber(env, 'PPA_MAX_RETRIES', DEFAULT_PPA_MAX_RETRIES, RETRY_COUNT_BOUNDS),
    retryBaseMs: readNumber(env, 'PPA_RETRY_BASE_MS', DEFAULT_PPA_RETRY_BASE_MS, RETRY_BASE_MS_BOUNDS),
    circuitBreakerThreshold: readNumber(
      env,
      'PPA_CIRCUIT_BREAKER_THRESHOLD',
      DEFAULT_PPA_CIRCUIT_BREAKER_THRESHOLD,
      CIRCUIT_BREAKER_THRESHOLD_BOUNDS,
    ),
    reprobeIntervalMs: readNumber(env, 'PPA_REPROBE_INTERVAL_MS', DEFAULT_PPA_REPROBE_INTERVAL_MS, INTERVAL_MS_BOUNDS),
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
  maxRetries: readNumber(env, 'JWS_MAX_RETRIES', DEFAULT_JWS_MAX_RETRIES, RETRY_COUNT_BOUNDS),
  retryBaseMs: readNumber(env, 'JWS_RETRY_BASE_MS', DEFAULT_JWS_RETRY_BASE_MS, RETRY_BASE_MS_BOUNDS),
  circuitBreakerThreshold: readNumber(
    env,
    'JWS_CIRCUIT_BREAKER_THRESHOLD',
    DEFAULT_JWS_CIRCUIT_BREAKER_THRESHOLD,
    CIRCUIT_BREAKER_THRESHOLD_BOUNDS,
  ),
  reprobeIntervalMs: readNumber(env, 'JWS_REPROBE_INTERVAL_MS', DEFAULT_JWS_REPROBE_INTERVAL_MS, INTERVAL_MS_BOUNDS),
  // Not named in qa-review-remediation.md's own F-07 table - added by F-01's
  // watch-retry follow-on after that table was written. Same "never a tight
  // loop against a live dependency" reasoning as every other interval here.
  watchRetryIntervalMs: readNumber(env, 'JWS_WATCH_RETRY_INTERVAL_MS', DEFAULT_JWS_WATCH_RETRY_INTERVAL_MS, INTERVAL_MS_BOUNDS),
  reloadDebounceMs: readNumber(env, 'JWS_RELOAD_DEBOUNCE_MS', DEFAULT_JWS_RELOAD_DEBOUNCE_MS, INTERVAL_MS_BOUNDS),
});

/** No default (qa-review-findings.md F-03) - a missing value must not silently fall back to this repo's own local-harness secret. */
const loadPii = (env: Environment): Configuration['pii'] => ({
  secretPath: readRequiredString(env, 'PII_SECRET_PATH'),
  maxRetries: readNumber(env, 'PII_MAX_RETRIES', DEFAULT_PII_MAX_RETRIES, RETRY_COUNT_BOUNDS),
  retryBaseMs: readNumber(env, 'PII_RETRY_BASE_MS', DEFAULT_PII_RETRY_BASE_MS, RETRY_BASE_MS_BOUNDS),
  circuitBreakerThreshold: readNumber(
    env,
    'PII_CIRCUIT_BREAKER_THRESHOLD',
    DEFAULT_PII_CIRCUIT_BREAKER_THRESHOLD,
    CIRCUIT_BREAKER_THRESHOLD_BOUNDS,
  ),
  reprobeIntervalMs: readNumber(env, 'PII_REPROBE_INTERVAL_MS', DEFAULT_PII_REPROBE_INTERVAL_MS, INTERVAL_MS_BOUNDS),
});

/** `webhookUrl` has no default - unset means the metrics-based sink alone is active, a complete and correct configuration, not a degraded one. */
const loadAlert = (env: Environment): Configuration['alert'] => ({
  webhookUrl: read(env, 'ALERT_WEBHOOK_URL'),
  webhookTimeoutMs: readNumber(env, 'ALERT_WEBHOOK_TIMEOUT_MS', DEFAULT_ALERT_WEBHOOK_TIMEOUT_MS, ALERT_WEBHOOK_TIMEOUT_MS_BOUNDS),
});

/**
 * The worst-case time one record's processing can block inside `eachMessage`
 * before kafkajs's runner gets a chance to heartbeat again (qa-review-findings.md
 * F-07/F-08 - F-08's own fix, heartbeating mid-burst, is what actually
 * removes the eviction risk; until it lands, this is the only thing standing
 * between a long burst and the broker evicting this consumer mid-record).
 * Mirrors `retry-backoff.service.ts`'s full-jitter ceiling: attempt `n`'s
 * delay is drawn from `[0, retryBaseMs * 2^(n-1)]`, so `maxRetries` attempts'
 * ceilings sum to `retryBaseMs * (2^maxRetries - 1)`. The PII/JWS local-
 * dependency bursts (`runTransientRetryBurst`) do no I/O per attempt; the PPA
 * burst (`runPpaRetryBurst`) does - each of its `maxRetries + 1` attempts
 * (the initial delivery plus each retry) is a real HTTP round trip bounded by
 * `timeoutMs`.
 */
const computeLocalDependencyBurstMaxMs = (retry: Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs'>): number =>
  retry.retryBaseMs * (RETRY_EXPONENT_BASE ** retry.maxRetries - 1);

const computePpaBurstMaxMs = (ppa: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'timeoutMs'>): number =>
  ppa.retryBaseMs * (RETRY_EXPONENT_BASE ** ppa.maxRetries - 1) + (ppa.maxRetries + 1) * ppa.timeoutMs;

/**
 * A single record can incur a PII (or JWS) local-dependency burst and *then*
 * a PPA delivery burst, sequentially, inside the same `eachMessage` call
 * (`resolveTransient` checks JWS, then PII, then falls through to PPA
 * delivery - `ingestion-consumer.service.ts`'s own module comment). Refusing
 * to start when either combined worst case exceeds `sessionTimeoutMs` turns a
 * silent, load-dependent consumer-group eviction into a boot-time config
 * error naming exactly which settings to change.
 */
const assertRetryBurstsFitSessionTimeout = (config: Configuration): void => {
  const ppaBurstMaxMs = computePpaBurstMaxMs(config.ppa);
  const piiBurstMaxMs = computeLocalDependencyBurstMaxMs(config.pii);
  const jwsBurstMaxMs = computeLocalDependencyBurstMaxMs(config.jws);
  const sessionTimeoutMs = config.kafka.sessionTimeoutMs;

  if (piiBurstMaxMs + ppaBurstMaxMs > sessionTimeoutMs) {
    throw new Error(
      `PII_* and PPA_* retry settings can block eachMessage for up to ${String(piiBurstMaxMs + ppaBurstMaxMs)}ms ` +
        `(PII burst ${String(piiBurstMaxMs)}ms + PPA burst ${String(ppaBurstMaxMs)}ms), which exceeds ` +
        `KAFKA_SESSION_TIMEOUT_MS (${String(sessionTimeoutMs)}ms) - the broker would evict this consumer mid-burst. ` +
        'Lower PII_MAX_RETRIES/PII_RETRY_BASE_MS/PPA_MAX_RETRIES/PPA_RETRY_BASE_MS/PPA_TIMEOUT_MS or raise KAFKA_SESSION_TIMEOUT_MS.',
    );
  }
  if (jwsBurstMaxMs + ppaBurstMaxMs > sessionTimeoutMs) {
    throw new Error(
      `JWS_* and PPA_* retry settings can block eachMessage for up to ${String(jwsBurstMaxMs + ppaBurstMaxMs)}ms ` +
        `(JWS burst ${String(jwsBurstMaxMs)}ms + PPA burst ${String(ppaBurstMaxMs)}ms), which exceeds ` +
        `KAFKA_SESSION_TIMEOUT_MS (${String(sessionTimeoutMs)}ms) - the broker would evict this consumer mid-burst. ` +
        'Lower JWS_MAX_RETRIES/JWS_RETRY_BASE_MS/PPA_MAX_RETRIES/PPA_RETRY_BASE_MS/PPA_TIMEOUT_MS or raise KAFKA_SESSION_TIMEOUT_MS.',
    );
  }
};

export const loadConfiguration = (env: Environment = process.env): Configuration => {
  const config: Configuration = {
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
  };
  assertRetryBurstsFitSessionTimeout(config);
  return config;
};
