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
}

/**
 * Delivery configuration. No PPA client exists yet - delivery is Phase 5
 * (plan.md §8); every value here is a placeholder, and the timeouts are FSD
 * Open Item #1, not agreed (plan.md §13.2).
 */
export interface PpaConfig {
  baseUrl: string;
  timeoutMs: number;
  maxRetries: number;
  retryBaseMs: number;
  reprobeIntervalMs: number;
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
 */
export interface PiiConfig {
  secretPath: string;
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
}
