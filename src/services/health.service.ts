// SPDX-License-Identifier: Apache-2.0
import type {
  HealthProvider,
  JwsKeyStoreReadiness,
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

/** Same rule as `resolvePiiSecretReadiness` above: read once from disk at startup, reloaded locally, never from a shared downstream. */
export const resolveJwsKeyStoreReadiness = (loaded: boolean): JwsKeyStoreReadiness => (loaded ? 'UP' : 'DOWN');

export const buildLiveness = (service: string): LivenessReport => ({ status: 'UP', service });

/** A PII secret or public-key store that failed to load also pulls `status` to `DOWN` - unable to tokenize or verify a signature must never look healthy. */
export const buildReadiness = (
  service: string,
  kafka: KafkaReadiness,
  piiSecret: PiiSecretReadiness,
  jwsKeyStore: JwsKeyStoreReadiness,
): ReadinessReport => ({
  status: kafka === 'DOWN' || piiSecret === 'DOWN' || jwsKeyStore === 'DOWN' ? 'DOWN' : 'UP',
  service,
  kafka,
  piiSecret,
  jwsKeyStore,
});

export const createHealthProvider = (
  service: string,
  kafkaReadiness: () => KafkaReadiness,
  piiSecretReadiness: () => PiiSecretReadiness,
  jwsKeyStoreReadiness: () => JwsKeyStoreReadiness,
): HealthProvider => ({
  liveness: () => buildLiveness(service),
  readiness: () => buildReadiness(service, kafkaReadiness(), piiSecretReadiness(), jwsKeyStoreReadiness()),
});
