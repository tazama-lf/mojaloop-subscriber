// SPDX-License-Identifier: Apache-2.0
import {
  buildLiveness,
  buildReadiness,
  createHealthProvider,
  resolveJwsKeyStoreReadiness,
  resolveKafkaReadiness,
  resolvePiiSecretReadiness,
} from '../src/services/health.service';

describe('resolveKafkaReadiness', () => {
  it('reports DISABLED when the consumer is switched off, whatever the connection state', () => {
    expect(resolveKafkaReadiness(false, false)).toBe('DISABLED');
    expect(resolveKafkaReadiness(false, true)).toBe('DISABLED');
  });

  it('reports UP when the consumer is enabled and connected', () => {
    expect(resolveKafkaReadiness(true, true)).toBe('UP');
  });

  it('reports DOWN when the consumer is enabled but not connected', () => {
    expect(resolveKafkaReadiness(true, false)).toBe('DOWN');
  });
});

describe('resolvePiiSecretReadiness', () => {
  it('reports UP when the secret loaded', () => {
    expect(resolvePiiSecretReadiness(true)).toBe('UP');
  });

  it('reports DOWN when the secret did not load - no DISABLED branch, unlike Kafka (US-PII-02 has no opt-out)', () => {
    expect(resolvePiiSecretReadiness(false)).toBe('DOWN');
  });
});

describe('resolveJwsKeyStoreReadiness (qa-review-findings.md F-01)', () => {
  it('reports UP when the key store loaded', () => {
    expect(resolveJwsKeyStoreReadiness(true)).toBe('UP');
  });

  it('reports DOWN when the key store did not load - no DISABLED branch, mirroring the PII secret', () => {
    expect(resolveJwsKeyStoreReadiness(false)).toBe('DOWN');
  });
});

describe('buildLiveness', () => {
  it('reports UP for the named service', () => {
    expect(buildLiveness('cch-mla')).toEqual({ status: 'UP', service: 'cch-mla' });
  });
});

describe('buildReadiness', () => {
  it('is ready when the consumer is connected, the secret loaded, and the key store loaded', () => {
    expect(buildReadiness('cch-mla', 'UP', 'UP', 'UP')).toEqual({
      status: 'UP',
      service: 'cch-mla',
      kafka: 'UP',
      piiSecret: 'UP',
      jwsKeyStore: 'UP',
    });
  });

  it('is ready when the consumer is deliberately disabled and both stores loaded - an absent broker is the configured intent', () => {
    expect(buildReadiness('cch-mla', 'DISABLED', 'UP', 'UP')).toEqual({
      status: 'UP',
      service: 'cch-mla',
      kafka: 'DISABLED',
      piiSecret: 'UP',
      jwsKeyStore: 'UP',
    });
  });

  it('is not ready when the consumer is enabled but disconnected, even with both stores loaded', () => {
    expect(buildReadiness('cch-mla', 'DOWN', 'UP', 'UP')).toEqual({
      status: 'DOWN',
      service: 'cch-mla',
      kafka: 'DOWN',
      piiSecret: 'UP',
      jwsKeyStore: 'UP',
    });
  });

  it('is not ready when the PII secret failed to load, even with Kafka and the key store fully healthy (US-PII-02 AC)', () => {
    expect(buildReadiness('cch-mla', 'UP', 'DOWN', 'UP')).toEqual({
      status: 'DOWN',
      service: 'cch-mla',
      kafka: 'UP',
      piiSecret: 'DOWN',
      jwsKeyStore: 'UP',
    });
  });

  it('is not ready when the DFSP public-key store failed to load, even with Kafka and the PII secret fully healthy (qa-review-findings.md F-01)', () => {
    expect(buildReadiness('cch-mla', 'UP', 'UP', 'DOWN')).toEqual({
      status: 'DOWN',
      service: 'cch-mla',
      kafka: 'UP',
      piiSecret: 'UP',
      jwsKeyStore: 'DOWN',
    });
  });

  it('is not ready when all three are down', () => {
    expect(buildReadiness('cch-mla', 'DOWN', 'DOWN', 'DOWN')).toEqual({
      status: 'DOWN',
      service: 'cch-mla',
      kafka: 'DOWN',
      piiSecret: 'DOWN',
      jwsKeyStore: 'DOWN',
    });
  });
});

describe('createHealthProvider', () => {
  it('re-reads consumer, secret, and key-store state on every readiness call rather than capturing it once', () => {
    let connected = false;
    let secretLoaded = false;
    let keyStoreLoaded = false;
    const provider = createHealthProvider(
      'cch-mla',
      () => resolveKafkaReadiness(true, connected),
      () => resolvePiiSecretReadiness(secretLoaded),
      () => resolveJwsKeyStoreReadiness(keyStoreLoaded),
    );

    expect(provider.readiness().status).toBe('DOWN');

    connected = true;
    expect(provider.readiness().status).toBe('DOWN'); // secret and key store still not loaded

    secretLoaded = true;
    expect(provider.readiness().status).toBe('DOWN'); // key store still not loaded

    keyStoreLoaded = true;
    expect(provider.readiness().status).toBe('UP');
    expect(provider.liveness()).toEqual({ status: 'UP', service: 'cch-mla' });
  });
});
