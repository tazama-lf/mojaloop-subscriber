// SPDX-License-Identifier: Apache-2.0
import {
  buildLiveness,
  buildReadiness,
  createHealthProvider,
  resolveKafkaLiveness,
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

describe('resolveKafkaLiveness', () => {
  it('reports DISABLED when the consumer is switched off, whatever its state', () => {
    expect(resolveKafkaLiveness(false, false)).toBe('DISABLED');
  });

  it('reports RUNNING while the consumer is alive', () => {
    expect(resolveKafkaLiveness(true, true)).toBe('RUNNING');
  });

  it('reports STOPPED once the consumer has stopped for good', () => {
    expect(resolveKafkaLiveness(true, false)).toBe('STOPPED');
  });
});

describe('buildLiveness', () => {
  it('reports UP while the consumer runs', () => {
    expect(buildLiveness('cch-mla', 'RUNNING')).toEqual({ status: 'UP', service: 'cch-mla', kafka: 'RUNNING' });
  });

  it('reports UP with the consumer deliberately disabled', () => {
    expect(buildLiveness('cch-mla', 'DISABLED')).toEqual({ status: 'UP', service: 'cch-mla', kafka: 'DISABLED' });
  });

  it('reports DOWN once the consumer has stopped, so the orchestrator restarts the process (CCH UAT round 5 D4)', () => {
    expect(buildLiveness('cch-mla', 'STOPPED')).toEqual({ status: 'DOWN', service: 'cch-mla', kafka: 'STOPPED' });
  });
});

describe('buildReadiness', () => {
  it('is ready when the consumer is connected and the secret loaded', () => {
    expect(buildReadiness('cch-mla', 'UP', 'UP')).toEqual({ status: 'UP', service: 'cch-mla', kafka: 'UP', piiSecret: 'UP' });
  });

  it('is ready when the consumer is deliberately disabled and the secret loaded - an absent broker is the configured intent', () => {
    expect(buildReadiness('cch-mla', 'DISABLED', 'UP')).toEqual({ status: 'UP', service: 'cch-mla', kafka: 'DISABLED', piiSecret: 'UP' });
  });

  it('is not ready when the consumer is enabled but disconnected, even with the secret loaded', () => {
    expect(buildReadiness('cch-mla', 'DOWN', 'UP')).toEqual({ status: 'DOWN', service: 'cch-mla', kafka: 'DOWN', piiSecret: 'UP' });
  });

  it('is not ready when the PII secret failed to load, even with Kafka fully healthy (US-PII-02 AC)', () => {
    expect(buildReadiness('cch-mla', 'UP', 'DOWN')).toEqual({ status: 'DOWN', service: 'cch-mla', kafka: 'UP', piiSecret: 'DOWN' });
  });

  it('is not ready when both are down', () => {
    expect(buildReadiness('cch-mla', 'DOWN', 'DOWN')).toEqual({ status: 'DOWN', service: 'cch-mla', kafka: 'DOWN', piiSecret: 'DOWN' });
  });

  it('reports exactly two readiness inputs - Kafka and the PII secret', () => {
    expect(Object.keys(buildReadiness('cch-mla', 'UP', 'UP')).sort()).toEqual(['kafka', 'piiSecret', 'service', 'status']);
  });
});

describe('createHealthProvider', () => {
  it('re-reads consumer and secret state on every readiness call rather than capturing it once', () => {
    let connected = false;
    let secretLoaded = false;
    let alive = true;
    const provider = createHealthProvider(
      'cch-mla',
      () => resolveKafkaReadiness(true, connected),
      () => resolvePiiSecretReadiness(secretLoaded),
      () => resolveKafkaLiveness(true, alive),
    );

    expect(provider.readiness().status).toBe('DOWN');

    connected = true;
    expect(provider.readiness().status).toBe('DOWN'); // secret still not loaded

    secretLoaded = true;
    expect(provider.readiness().status).toBe('UP');
    expect(provider.liveness()).toEqual({ status: 'UP', service: 'cch-mla', kafka: 'RUNNING' });

    alive = false;
    expect(provider.liveness().status).toBe('DOWN');
  });
});
