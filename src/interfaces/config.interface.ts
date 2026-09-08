// SPDX-License-Identifier: Apache-2.0

export interface KafkaConfig {
  /**
   * When false the service starts, serves its HTTP surface and passes health
   * checks with no broker present (plan.md §3.3). Readiness reports the
   * consumer as DISABLED rather than DOWN.
   */
  enabled: boolean;
  brokers: string[];
  clientId: string;
  /**
   * R-18: must be dedicated to the MLA. A reused DRPP-internal group name can
   * steal partition assignments from a live payment-path handler. The real
   * value is issued by CCH (plan.md §13.2).
   */
  groupId: string;
  fromBeginning: boolean;
  /** MLA's sole Kafka ingress - the audit topic, not a per-action primary topic (core-knowledge.md §2.1). */
  auditTopic: string;
  /** Phase 6 (`plan.md` §9, US-MON-01): how often `KafkaClient` polls the broker's admin API for the per-partition `mla_consumer_lag` gauge (high-water mark minus this group's own committed offset). */
  lagPollIntervalMs: number;
}

/**
 * Delivery configuration (US-MLA-06/07, Phase 5, `plan.md` §8). `baseUrl` is
 * the single stable service name/load-balancer address the story requires -
 * never an individual replica address (core-knowledge.md §3.4). The three
 * cert paths are MLA's own mTLS identity for talking to PPA - distinct from
 * `JwsConfig.publicKeyDir` (verifying a *DFSP's* signature) and
 * `PiiConfig.secretPath` (tokenization); no default here points at a real
 * production location, only at this repo's own local-harness certs
 * (`tools/ppa-stub/certs/`, generated via `npm run certs:generate`). The
 * timeout is FSD Open Item #1, not formally agreed (`plan.md` §13.2) - built
 * against the decided default, `plan.md` §8.1 #1.
 */
export interface PpaConfig {
  baseUrl: string;
  timeoutMs: number;
  maxRetries: number;
  retryBaseMs: number;
  /** Consecutive failures, per partition, before that partition's own `PpaCircuitBreaker` counter trips (`plan.md` §8.1 #2's decided default, 5). */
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
 * US-MLA-05's "configurable key store" (core-knowledge.md §3.3). A directory
 * of `<dfspId>.pem` files, watched for changes so adding a key never
 * requires a restart (`public-key-store.client.ts`). Real DFSP keys are
 * blocked pending COMESA (`plan.md` §13.1/§14 Q1); local work populates this
 * directory via `npm run keys:generate` (`tools/dfsp-keys`).
 */
export interface JwsConfig {
  publicKeyDir: string;
}

/**
 * US-PII-02's "loaded once, when the service starts, from a securely mounted
 * location" (core-knowledge.md §4.2). One file, not a watched directory —
 * see `pii-secret.client.ts`'s class comment for why this deliberately does
 * not mirror `JwsConfig`'s hot-reload behaviour. The real value is a
 * production secret whose ownership and rotation strategy are both still
 * open (`plan.md` §7.1 #2, #4); local work populates this path via
 * `npm run pii-secret:generate` (`tools/pii-secret`).
 *
 * **The four retry/breaker fields below implement COMESA's [2026-09-04]
 * fail-mode answer** (`plan.md` §7.1 #1, gate item #1 in
 * `continue - before phase 5.md` §2): a tokenization failure is transient
 * (retry, park, feed a breaker), not permanent (skip once, log). Configured
 * independently from `PpaConfig`'s own retry/breaker fields (N6) even though
 * the shipped defaults mirror them for consistency, per COMESA's own
 * recommendation — this is a genuinely different failure domain (a single
 * process-wide secret, not a per-call HTTP dependency) and may need tuning
 * separately from PPA's once COMESA gives real values for either.
 */
export interface PiiConfig {
  secretPath: string;
  /** Retries after the initial attempt before an event is parked. Mirrors `PpaConfig.maxRetries`'s default (3). */
  maxRetries: number;
  /** Base backoff in ms for the exponential 1×/2×/4× sequence, before genuinely random jitter is added. Mirrors `PpaConfig.retryBaseMs`'s default (1000). */
  retryBaseMs: number;
  /** Consecutive failures (burst exhaustion or a parked reprobe) before the breaker trips. Mirrors `PpaConfig.circuitBreakerThreshold`'s own default (5, `plan.md` §8.1 #2) — scoped process-wide here versus per-partition there (`circuit-breaker.service.ts`'s own comment on why), configured independently regardless. */
  circuitBreakerThreshold: number;
  /** How often a parked event is reprobed once the initial retry burst is exhausted. Mirrors `PpaConfig.reprobeIntervalMs`'s default (10000). */
  reprobeIntervalMs: number;
}

/**
 * Phase 6's fourth checklist item (`plan.md` §9). **The sink is deliberately
 * configurable, not a hardcoded destination** (N6; `plan.md` §9's own
 * Blocked note: "leave the alert sink configurable") - R-37 (alerting
 * destination/routing) is still open with CCH. The metrics-based path
 * (`mla_alerts_total{type,severity}`, `clients/metrics.client.ts`) is always
 * active regardless of this config, and is the primary sink for a
 * Prometheus/Alertmanager stack (IDD §10) - a rule watches the counter, no
 * destination decision required to build it. `webhookUrl` is a second,
 * optional direct-notification sink for when a concrete destination exists
 * (Slack/PagerDuty/a generic webhook receiver) before Alertmanager rules are
 * authored - unset by default, since no destination is decided yet.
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
