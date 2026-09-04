// SPDX-License-Identifier: Apache-2.0

/**
 * DISABLED is a deliberate third state, not an error: with `KAFKA_ENABLED=false`
 * an absent broker is the configured intent, so the instance is ready.
 */
export type KafkaReadiness = 'DISABLED' | 'UP' | 'DOWN';

/**
 * No `DISABLED` counterpart, unlike `KafkaReadiness`: US-PII-02 names no
 * opt-out for tokenization the way `KAFKA_ENABLED=false` gives local dev a
 * broker-free start (core-knowledge.md §4.2). A secret either loaded or it
 * did not.
 */
export type PiiSecretReadiness = 'UP' | 'DOWN';

export type HealthStatus = 'UP' | 'DOWN';

export interface LivenessReport {
  status: HealthStatus;
  service: string;
}

export interface ReadinessReport {
  status: HealthStatus;
  service: string;
  kafka: KafkaReadiness;
  /** US-PII-02 AC: "if the secret didn't load, the service should not report ready" — engineering-rules.md §8. */
  piiSecret: PiiSecretReadiness;
}

/**
 * What the HTTP adapter is handed at the composition root, so `clients/` never
 * imports `services/` (engineering-rules.md §2.1).
 */
export interface HealthProvider {
  liveness: () => LivenessReport;
  readiness: () => ReadinessReport;
}
