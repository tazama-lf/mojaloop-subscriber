// SPDX-License-Identifier: Apache-2.0

/**
 * DISABLED is a deliberate third state, not an error: with `KAFKA_ENABLED=false`
 * an absent broker is the configured intent, so the instance is ready.
 */
export type KafkaReadiness = 'DISABLED' | 'UP' | 'DOWN';

export type HealthStatus = 'UP' | 'DOWN';

export interface LivenessReport {
  status: HealthStatus;
  service: string;
}

export interface ReadinessReport {
  status: HealthStatus;
  service: string;
  kafka: KafkaReadiness;
}

/**
 * What the HTTP adapter is handed at the composition root, so `clients/` never
 * imports `services/` (engineering-rules.md §2.1).
 */
export interface HealthProvider {
  liveness: () => LivenessReport;
  readiness: () => ReadinessReport;
}
