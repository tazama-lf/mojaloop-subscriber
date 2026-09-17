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
  /** `loadConfiguration` refuses to start if the worst-case retry/breaker blocking time it computes would exceed this. */
  sessionTimeoutMs: number;
  /** kafkajs's own default of 1 blocks every other partition on a retry burst; raising this changes nothing about per-partition ordering. */
  partitionsConsumedConcurrently: number;
}

/** `baseUrl` is a single stable service name/load-balancer address, never an individual replica. No default points at a real production location. */
export interface PpaConfig {
  baseUrl: string;
  /** Where `GET /health/ready` is reached - independent of `baseUrl` since health endpoints don't require mTLS. Defaults to `baseUrl` when unset. */
  healthBaseUrl: string;
  timeoutMs: number;
  maxRetries: number;
  retryBaseMs: number;
  /** Consecutive failures, per partition, before that partition's own `PpaCircuitBreaker` trips. */
  circuitBreakerThreshold: number;
  reprobeIntervalMs: number;
  /** Testing-only bypass, defaults `false`. When `true`, `deliver()` speaks plain HTTP with no client
   * certificate - the four business endpoints normally require mTLS unconditionally. Loudly observable
   * (mla_ppa_mtls_bypassed). The three cert paths below are not required when this is set. */
  mtlsDisabled: boolean;
  /** MLA's own client certificate, presented to PPA during the mTLS handshake. Not required when `mtlsDisabled` is true. */
  clientCertPath: string;
  /** The private key matching `clientCertPath`. Not required when `mtlsDisabled` is true. */
  clientKeyPath: string;
  /** The CA certificate MLA trusts PPA's server certificate against. Not required when `mtlsDisabled` is true. */
  caCertPath: string;
}

/** A directory of `<dfspId>.pem` files, watched for changes so adding a key never requires a restart. */
export interface JwsConfig {
  publicKeyDir: string;
  /** Testing-only bypass, defaults `false`. When `true`, `verifyJws` never runs - every record is
   * treated as signature-valid. Loudly observable (mla_jws_validation_bypassed). */
  validationDisabled: boolean;
  /** Retries after the initial attempt before an event is parked. Mirrors `PiiConfig.maxRetries`'s own default (3). */
  maxRetries: number;
  /** Base backoff in ms for the exponential 1x/2x/4x sequence, before jitter. Mirrors `PiiConfig.retryBaseMs`'s own default (1000). */
  retryBaseMs: number;
  /** Consecutive failures before the breaker trips - scoped process-wide, like the PII breaker, unlike PPA's per-partition one. */
  circuitBreakerThreshold: number;
  /** How often a parked event is reprobed once the initial retry burst is exhausted. */
  reprobeIntervalMs: number;
  /** How often the client retries attaching its directory watch after a failed attempt - without this, a directory appearing later never self-heals short of a restart. */
  watchRetryIntervalMs: number;
  /** How long the client waits after the last watch event before reloading, coalescing a burst of filesystem events so `reload()` never reads a truncated PEM mid-write. */
  reloadDebounceMs: number;
}

/** Loaded once at service start from a securely mounted location - one file, not a watched directory like `JwsConfig`'s hot-reload. */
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

/** The metrics-based path is always active regardless of this config; `webhookUrl` is a second, optional direct-notification sink. */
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
