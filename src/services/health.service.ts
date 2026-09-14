// SPDX-License-Identifier: Apache-2.0
import type { HealthProvider, KafkaReadiness, LivenessReport, PiiSecretReadiness, ReadinessReport } from '../interfaces/health.interface';

/**
 * Health reporting, as pure functions over instance-local state.
 *
 * Readiness is instance-local *only* - process up, config loaded, local
 * consumer state, local secret-load state. It never probes PPA: a shared
 * downstream gating readiness would pull every healthy replica out of
 * rotation over one dependency's outage. PPA being unavailable is
 * back-pressure, handled by retry and the circuit breaker.
 *
 * The PII secret's load state is instance-local by the same test Kafka's
 * connection state already passes - read once, from disk, at this replica's
 * own startup - so folding it into `/health/ready` is the same rule already
 * governing `kafka`, not a new exception to it.
 */

export const resolveKafkaReadiness = (enabled: boolean, connected: boolean): KafkaReadiness => {
  if (!enabled) return 'DISABLED';
  return connected ? 'UP' : 'DOWN';
};

/** No `DISABLED` branch - tokenization has no opt-out to mirror `KAFKA_ENABLED=false`. */
export const resolvePiiSecretReadiness = (loaded: boolean): PiiSecretReadiness => (loaded ? 'UP' : 'DOWN');

export const buildLiveness = (service: string): LivenessReport => ({ status: 'UP', service });

/**
 * An MLA whose consumer is configured but not connected has nothing to do,
 * so it reports DOWN. A consumer deliberately disabled is not a fault. A PII
 * secret that failed to load always pulls `status` to `DOWN` too - forwarding
 * a QUOTE/FXQUOTE with this replica unable to tokenize must never look
 * healthy.
 */
export const buildReadiness = (service: string, kafka: KafkaReadiness, piiSecret: PiiSecretReadiness): ReadinessReport => ({
  status: kafka === 'DOWN' || piiSecret === 'DOWN' ? 'DOWN' : 'UP',
  service,
  kafka,
  piiSecret,
});

export const createHealthProvider = (
  service: string,
  kafkaReadiness: () => KafkaReadiness,
  piiSecretReadiness: () => PiiSecretReadiness,
): HealthProvider => ({
  liveness: () => buildLiveness(service),
  readiness: () => buildReadiness(service, kafkaReadiness(), piiSecretReadiness()),
});
