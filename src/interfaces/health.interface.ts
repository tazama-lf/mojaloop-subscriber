// SPDX-License-Identifier: Apache-2.0

/** DISABLED is a deliberate third state, not an error - an absent broker is the configured intent, so the instance is ready. */
export type KafkaReadiness = 'DISABLED' | 'UP' | 'DOWN';

/** No `DISABLED` counterpart, unlike `KafkaReadiness` - a secret either loaded or it did not. */
export type PiiSecretReadiness = 'UP' | 'DOWN';

/** No `DISABLED` counterpart either - the DFSP public-key store has no opt-out to mirror `KAFKA_ENABLED=false` (qa-review-findings.md F-01, folding key-store load state into readiness the same way the PII secret's own load state already is). */
export type JwsKeyStoreReadiness = 'UP' | 'DOWN';

export type HealthStatus = 'UP' | 'DOWN';

export interface LivenessReport {
  status: HealthStatus;
  service: string;
}

export interface ReadinessReport {
  status: HealthStatus;
  service: string;
  kafka: KafkaReadiness;
  /** If the secret didn't load, the service does not report ready. */
  piiSecret: PiiSecretReadiness;
  /** If the DFSP public-key store failed to load, the service does not report ready - same rule, same reason as `piiSecret` above (F-01). */
  jwsKeyStore: JwsKeyStoreReadiness;
}

/** What the HTTP adapter is handed at the composition root, so `clients/` never imports `services/`. */
export interface HealthProvider {
  liveness: () => LivenessReport;
  readiness: () => ReadinessReport;
}
