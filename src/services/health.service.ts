// SPDX-License-Identifier: Apache-2.0
import type { HealthProvider, KafkaReadiness, LivenessReport, PiiSecretReadiness, ReadinessReport } from '../interfaces/health.interface';

/**
 * Health reporting, as pure functions over instance-local state.
 *
 * Readiness is instance-local *only* - process up, config loaded, local
 * consumer state, local secret-load state. It never probes the PPA: a shared
 * downstream gating readiness pulls every healthy replica out of rotation
 * over one dependency's outage (engineering-rules.md §8, §14). PPA being
 * unavailable is back-pressure, handled by retry and the circuit breaker in
 * Phase 5.
 *
 * **The PII secret's load state is instance-local by the same test Kafka's
 * connection state already passes** — it is read once, from disk, at this
 * replica's own startup, never from a shared downstream — so folding it into
 * `/health/ready` here is the *same* rule already governing `kafka`, not a
 * new exception to it. This reads engineering-rules.md §8 ("if a secret
 * fails to load, the service does not report ready") as the specific
 * authority for this exact case, not §6.1's general Fatal-failure example
 * table (which would suggest refusing to start outright) — US-PII-02's own
 * AC and core-knowledge.md §4.2 are unambiguous that the required behaviour
 * is a readiness signal, matching §8 verbatim; `pii-secret.client.ts`'s own
 * comment carries the same note where the load itself happens.
 */

export const resolveKafkaReadiness = (enabled: boolean, connected: boolean): KafkaReadiness => {
  if (!enabled) return 'DISABLED';
  return connected ? 'UP' : 'DOWN';
};

/** No `DISABLED` branch — see `PiiSecretReadiness`'s own comment on why tokenization has no opt-out to mirror `KAFKA_ENABLED=false`. */
export const resolvePiiSecretReadiness = (loaded: boolean): PiiSecretReadiness => (loaded ? 'UP' : 'DOWN');

export const buildLiveness = (service: string): LivenessReport => ({ status: 'UP', service });

/**
 * An MLA whose consumer is configured but not connected has nothing to do, so
 * it reports DOWN and is taken out of rotation. A consumer deliberately
 * disabled is not a fault. A PII secret that failed to load is never treated
 * as a fault to tolerate either way - `piiSecret: 'DOWN'` always pulls
 * `status` to `DOWN`, since forwarding a QUOTE/FXQUOTE with this replica
 * unable to tokenize is exactly what US-PII-02's readiness requirement
 * exists to prevent from looking healthy.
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
