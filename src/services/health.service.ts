// SPDX-License-Identifier: Apache-2.0
import type {
  HealthProvider,
  KafkaLiveness,
  KafkaReadiness,
  LivenessReport,
  PiiSecretReadiness,
  ReadinessReport,
} from '../interfaces/health.interface';

/** Readiness is instance-local only; it never probes PPA - a shared downstream gating readiness would pull every healthy replica out of rotation over one outage. */

export const resolveKafkaReadiness = (enabled: boolean, connected: boolean): KafkaReadiness => {
  if (!enabled) return 'DISABLED';
  return connected ? 'UP' : 'DOWN';
};

/** No `DISABLED` branch - tokenization has no opt-out to mirror `KAFKA_ENABLED=false`. */
export const resolvePiiSecretReadiness = (loaded: boolean): PiiSecretReadiness => (loaded ? 'UP' : 'DOWN');

export const resolveKafkaLiveness = (enabled: boolean, alive: boolean): KafkaLiveness => {
  if (!enabled) return 'DISABLED';
  return alive ? 'RUNNING' : 'STOPPED';
};

export const buildLiveness = (service: string, kafka: KafkaLiveness): LivenessReport => ({
  status: kafka === 'STOPPED' ? 'DOWN' : 'UP',
  service,
  kafka,
});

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
  kafkaLiveness: () => KafkaLiveness,
): HealthProvider => ({
  liveness: () => buildLiveness(service, kafkaLiveness()),
  readiness: () => buildReadiness(service, kafkaReadiness(), piiSecretReadiness()),
});
