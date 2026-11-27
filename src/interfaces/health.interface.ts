// SPDX-License-Identifier: Apache-2.0

/** DISABLED is a deliberate third state, not an error - an absent broker is the configured intent, so the instance is ready. */
export type KafkaReadiness = 'DISABLED' | 'UP' | 'DOWN';

/** No `DISABLED` counterpart, unlike `KafkaReadiness` - a secret either loaded or it did not. */
export type PiiSecretReadiness = 'UP' | 'DOWN';

export type HealthStatus = 'UP' | 'DOWN';

/** STOPPED fails liveness: a consumer that has stopped for good leaves the process up but idle, which only a restart fixes. */
export type KafkaLiveness = 'DISABLED' | 'RUNNING' | 'STOPPED';

export interface LivenessReport {
  status: HealthStatus;
  service: string;
  kafka: KafkaLiveness;
}

export interface ReadinessReport {
  status: HealthStatus;
  service: string;
  kafka: KafkaReadiness;
  /** If the secret didn't load, the service does not report ready. */
  piiSecret: PiiSecretReadiness;
}

/** What the HTTP adapter is handed at the composition root, so `clients/` never imports `services/`. */
export interface HealthProvider {
  liveness: () => LivenessReport;
  readiness: () => ReadinessReport;
}
