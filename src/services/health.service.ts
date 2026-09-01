// SPDX-License-Identifier: Apache-2.0
import type { HealthProvider, KafkaReadiness, LivenessReport, ReadinessReport } from '../interfaces/health.interface';

/**
 * Health reporting, as pure functions over instance-local state.
 *
 * Readiness is instance-local *only* - process up, config loaded, local
 * consumer state. It never probes the PPA: a shared downstream gating
 * readiness pulls every healthy replica out of rotation over one dependency's
 * outage (engineering-rules.md §8, §14). PPA being unavailable is back-pressure,
 * handled by retry and the circuit breaker in Phase 5.
 */

export const resolveKafkaReadiness = (enabled: boolean, connected: boolean): KafkaReadiness => {
  if (!enabled) return 'DISABLED';
  return connected ? 'UP' : 'DOWN';
};

export const buildLiveness = (service: string): LivenessReport => ({ status: 'UP', service });

/**
 * An MLA whose consumer is configured but not connected has nothing to do, so
 * it reports DOWN and is taken out of rotation. A consumer deliberately
 * disabled is not a fault.
 */
export const buildReadiness = (service: string, kafka: KafkaReadiness): ReadinessReport => ({
  status: kafka === 'DOWN' ? 'DOWN' : 'UP',
  service,
  kafka,
});

export const createHealthProvider = (service: string, kafkaReadiness: () => KafkaReadiness): HealthProvider => ({
  liveness: () => buildLiveness(service),
  readiness: () => buildReadiness(service, kafkaReadiness()),
});
