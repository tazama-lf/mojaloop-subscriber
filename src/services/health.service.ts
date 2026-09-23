// SPDX-License-Identifier: Apache-2.0
import type { HealthProvider, KafkaReadiness, LivenessReport, PiiSecretReadiness, ReadinessReport } from '../interfaces/health.interface';

/** Readiness is instance-local only; it never probes PPA - a shared downstream gating readiness would pull every healthy replica out of rotation over one outage. */

export const resolveKafkaReadiness = (enabled: boolean, connected: boolean): KafkaReadiness => {
  if (!enabled) return 'DISABLED';
  return connected ? 'UP' : 'DOWN';
};

/** No `DISABLED` branch - tokenization has no opt-out to mirror `KAFKA_ENABLED=false`. */
export const resolvePiiSecretReadiness = (loaded: boolean): PiiSecretReadiness => (loaded ? 'UP' : 'DOWN');

export const buildLiveness = (service: string): LivenessReport => ({ status: 'UP', service });

/** A PII secret that failed to load also pulls `status` to `DOWN` - unable to tokenize must never look healthy. */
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
