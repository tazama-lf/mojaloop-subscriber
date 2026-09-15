// SPDX-License-Identifier: Apache-2.0

export interface KafkaConfig {
  /** When false the service starts, serves HTTP, and passes health checks with no broker present. Readiness reports DISABLED, not DOWN. */
  enabled: boolean;
  brokers: string[];
  clientId: string;
  /** Must be dedicated to the MLA - a reused DRPP-internal group name can steal partition assignments from a live payment-path handler. */
  groupId: string;
  fromBeginning: boolean;
  /** MLA's sole Kafka ingress - the audit topic, not a per-action primary topic. */
  auditTopic: string;
  /** How often `KafkaClient` polls the broker's admin API for the per-partition `mla_consumer_lag` gauge. */
  lagPollIntervalMs: number;
  /**
   * Passed to kafkajs's `consumer({ sessionTimeout })` explicitly rather than
   * left at its own default (qa-review-findings.md F-07) - the retry/breaker
   * settings below (`PpaConfig`/`PiiConfig`/`JwsConfig`) can block `eachMessage`
   * for real time, and whether that risks a broker-side eviction depends on
   * this value being known, not assumed. `loadConfiguration` refuses to start
   * if the worst-case blocking time it computes from those settings would
   * exceed this.
   */
  sessionTimeoutMs: number;
  /**
   * Passed to kafkajs's `consumer.run({ partitionsConsumedConcurrently })`
   * (qa-review-findings.md F-08) - kafkajs's own default of 1 means the
   * `await` inside `eachMessage` for a retry burst on one partition blocks
   * every other partition too, coupling unrelated corridors' latency to
   * whichever one happens to be having a transient PPA/PII/JWS problem.
   * kafkajs still processes one message at a time *within* a partition, so
   * raising this changes nothing about per-partition ordering. N6: the
   * topic's real partition count is CCH's to state, not a value this
   * codebase should guess or hardcode from.
   */
  partitionsConsumedConcurrently: number;
}

/**
 * Delivery configuration. `baseUrl` is a single stable service name/load-balancer
 * address - never an individual replica. The three cert paths are MLA's own
 * mTLS identity for talking to PPA; no default here points at a real
 * production location, only at this repo's own local-harness certs.
 */
export interface PpaConfig {
  baseUrl: string;
  /**
   * Where `GET /health/ready` is reached (qa-review-findings.md F-05) -
   * deliberately independent of `baseUrl`, not merely a different path on
   * it. core-knowledge.md §6.2: "mTLS required on all POST endpoints" names
   * only the four business routes; the two GET health endpoints are not
   * among them, and PPA's own health-check ingress is TBC pending the real
   * environment (`environment-simulation.md` §4). Defaults to `baseUrl`
   * (same ingress, same trust) when unset - the harness overrides this to
   * `ppa-stub`'s own unauthenticated control port (`tools/ppa-stub/index.ts`'s
   * documented two-listener split), which is not a production shape to copy,
   * only the one concrete example available today.
   */
  healthBaseUrl: string;
  timeoutMs: number;
  maxRetries: number;
  retryBaseMs: number;
  /** Consecutive failures, per partition, before that partition's own `PpaCircuitBreaker` trips. */
  circuitBreakerThreshold: number;
  reprobeIntervalMs: number;
  /** MLA's own client certificate, presented to PPA during the mTLS handshake. */
  clientCertPath: string;
  /** The private key matching `clientCertPath`. */
  clientKeyPath: string;
  /** The CA certificate MLA trusts PPA's server certificate against. */
  caCertPath: string;
}

/**
 * A directory of `<dfspId>.pem` files, watched for changes so adding a key
 * never requires a restart (`public-key-store.client.ts`).
 *
 * The four retry/breaker fields below treat a key-store outage as transient
 * (retry, park, feed a breaker) rather than a permanent per-event rejection
 * (qa-review-findings.md F-01) - the same local-dependency-outage shape
 * `PiiConfig`'s own four fields already give the PII secret, configured
 * independently (N6) even though the shipped defaults mirror them.
 */
export interface JwsConfig {
  publicKeyDir: string;
  /** Retries after the initial attempt before an event is parked. Mirrors `PiiConfig.maxRetries`'s own default (3). */
  maxRetries: number;
  /** Base backoff in ms for the exponential 1x/2x/4x sequence, before jitter. Mirrors `PiiConfig.retryBaseMs`'s own default (1000). */
  retryBaseMs: number;
  /** Consecutive failures before the breaker trips - scoped process-wide, like the PII breaker, unlike PPA's per-partition one. */
  circuitBreakerThreshold: number;
  /** How often a parked event is reprobed once the initial retry burst is exhausted. */
  reprobeIntervalMs: number;
  /**
   * How often `FilePublicKeyStoreClient` retries attaching its directory
   * watch after a failed attempt (e.g. `publicKeyDir` not existing yet at
   * boot) - without this, a directory that appears after the process has
   * already started never self-heals short of a restart (qa-review-findings.md
   * F-01 follow-on, found during that finding's live verification).
   */
  watchRetryIntervalMs: number;
  /**
   * How long `FilePublicKeyStoreClient` waits after the *last* directory
   * watch event before reloading, coalescing a burst of filesystem events
   * (a multi-file key rotation, or even a single large `cp`) into one
   * reload that runs after the writes have settled (qa-review-findings.md
   * F-06). Without this, `reload()` can run mid-write and read a truncated
   * PEM.
   */
  reloadDebounceMs: number;
}

/**
 * Loaded once, when the service starts, from a securely mounted location.
 * One file, not a watched directory - see `pii-secret.client.ts` for why
 * this doesn't mirror `JwsConfig`'s hot-reload.
 *
 * The retry/breaker fields below treat a tokenization failure as transient
 * (retry, park, feed a breaker), configured independently from `PpaConfig`'s
 * own fields even though the shipped defaults mirror them.
 */
export interface PiiConfig {
  secretPath: string;
  /** Retries after the initial attempt before an event is parked. */
  maxRetries: number;
  /** Base backoff in ms for the exponential 1x/2x/4x sequence, before jitter. */
  retryBaseMs: number;
  /** Consecutive failures before the breaker trips - scoped process-wide, unlike PPA's per-partition breaker. */
  circuitBreakerThreshold: number;
  /** How often a parked event is reprobed once the initial retry burst is exhausted. */
  reprobeIntervalMs: number;
}

/**
 * The sink is deliberately configurable, not a hardcoded destination. The
 * metrics-based path is always active regardless of this config; `webhookUrl`
 * is a second, optional direct-notification sink, unset by default.
 */
export interface AlertConfig {
  webhookUrl?: string;
  webhookTimeoutMs: number;
}

export interface Configuration {
  functionName: string;
  nodeEnv: string;
  host: string;
  port: number;
  logLevel: string;
  logPretty: boolean;
  kafka: KafkaConfig;
  ppa: PpaConfig;
  jws: JwsConfig;
  pii: PiiConfig;
  alert: AlertConfig;
}
