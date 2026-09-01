// SPDX-License-Identifier: Apache-2.0
import { buildLiveness, buildReadiness, createHealthProvider, resolveKafkaReadiness } from '../src/services/health.service';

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

describe('buildLiveness', () => {
  it('reports UP for the named service', () => {
    expect(buildLiveness('cch-mla')).toEqual({ status: 'UP', service: 'cch-mla' });
  });
});

describe('buildReadiness', () => {
  it('is ready when the consumer is connected', () => {
    expect(buildReadiness('cch-mla', 'UP')).toEqual({ status: 'UP', service: 'cch-mla', kafka: 'UP' });
  });

  it('is ready when the consumer is deliberately disabled - an absent broker is the configured intent', () => {
    expect(buildReadiness('cch-mla', 'DISABLED')).toEqual({ status: 'UP', service: 'cch-mla', kafka: 'DISABLED' });
  });

  it('is not ready when the consumer is enabled but disconnected', () => {
    expect(buildReadiness('cch-mla', 'DOWN')).toEqual({ status: 'DOWN', service: 'cch-mla', kafka: 'DOWN' });
  });
});

describe('createHealthProvider', () => {
  it('re-reads consumer state on every readiness call rather than capturing it once', () => {
    let connected = false;
    const provider = createHealthProvider('cch-mla', () => resolveKafkaReadiness(true, connected));

    expect(provider.readiness().status).toBe('DOWN');

    connected = true;

    expect(provider.readiness().status).toBe('UP');
    expect(provider.liveness()).toEqual({ status: 'UP', service: 'cch-mla' });
  });
});
