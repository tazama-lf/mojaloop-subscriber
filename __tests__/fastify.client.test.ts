// SPDX-License-Identifier: Apache-2.0
import type { FastifyInstance } from 'fastify';
import { createHttpServer } from '../src/clients/fastify.client';
import type { HealthProvider, LivenessReport, ReadinessReport } from '../src/interfaces/health.interface';
import type { Metrics } from '../src/interfaces/metrics.interface';

/**
 * The HTTP contract the orchestrator reads: a readiness report that says DOWN
 * must arrive as a 503, or an instance that cannot consume stays in rotation.
 * Phase 6 (`plan.md` §9) adds `/metrics`, tested in its own describe block
 * below - this file's own `Metrics` fake never needs a real `prom-client`
 * registry (`metrics.client.test.ts` is that adapter's own suite).
 */

const LIVE: LivenessReport = { status: 'UP', service: 'cch-mla', kafka: 'RUNNING' };

const providerReporting = (readiness: ReadinessReport, liveness: LivenessReport = LIVE): HealthProvider => ({
  liveness: () => liveness,
  readiness: () => readiness,
});

const buildMetrics = (snapshot = ''): jest.Mocked<Metrics> => ({
  incrementSkip: jest.fn(),
  incrementRejection: jest.fn(),
  incrementTokenizationFailure: jest.fn(),
  incrementForwarded: jest.fn(),
  incrementDeliveryOutcome: jest.fn(),
  setPiiBreakerState: jest.fn(),
  setPpaMtlsBypassed: jest.fn(),
  setPpaBreakerState: jest.fn(),
  setPartitionPaused: jest.fn(),
  setParkAgeSeconds: jest.fn(),
  clearParkAgeSeconds: jest.fn(),
  setConsumerLag: jest.fn(),
  observeAckLatencyMs: jest.fn(),
  incrementAlert: jest.fn(),
  incrementAlertDropped: jest.fn(),
  render: jest.fn().mockResolvedValue(snapshot),
});

describe('health endpoints', () => {
  let server: FastifyInstance;

  afterEach(async () => {
    await server.close();
  });

  it('serves liveness as 200 while the consumer runs, even when readiness is DOWN', async () => {
    server = createHttpServer(providerReporting({ status: 'DOWN', service: 'cch-mla', kafka: 'DOWN', piiSecret: 'UP' }), buildMetrics());

    const response = await server.inject({ method: 'GET', url: '/health/live' });

    expect(response.statusCode).toBe(200);
    expect(response.json()).toEqual(LIVE);
  });

  it('serves liveness as 503 once the consumer has stopped, so the orchestrator restarts the pod (CCH UAT round 5 D4)', async () => {
    const stopped: LivenessReport = { status: 'DOWN', service: 'cch-mla', kafka: 'STOPPED' };
    server = createHttpServer(
      providerReporting({ status: 'DOWN', service: 'cch-mla', kafka: 'DOWN', piiSecret: 'UP' }, stopped),
      buildMetrics(),
    );

    const response = await server.inject({ method: 'GET', url: '/health/live' });

    expect(response.statusCode).toBe(503);
    expect(response.json()).toEqual(stopped);
  });

  it('serves readiness as 200 when the report is UP', async () => {
    const report: ReadinessReport = { status: 'UP', service: 'cch-mla', kafka: 'DISABLED', piiSecret: 'UP' };
    server = createHttpServer(providerReporting(report), buildMetrics());

    const response = await server.inject({ method: 'GET', url: '/health/ready' });

    expect(response.statusCode).toBe(200);
    expect(response.json()).toEqual(report);
  });

  it('serves readiness as 503 when the report is DOWN', async () => {
    const report: ReadinessReport = { status: 'DOWN', service: 'cch-mla', kafka: 'DOWN', piiSecret: 'UP' };
    server = createHttpServer(providerReporting(report), buildMetrics());

    const response = await server.inject({ method: 'GET', url: '/health/ready' });

    expect(response.statusCode).toBe(503);
    expect(response.json()).toEqual(report);
  });

  it('serves readiness as 503 when only the PII secret is down - kafka healthy is not enough (US-PII-02)', async () => {
    const report: ReadinessReport = { status: 'DOWN', service: 'cch-mla', kafka: 'UP', piiSecret: 'DOWN' };
    server = createHttpServer(providerReporting(report), buildMetrics());

    const response = await server.inject({ method: 'GET', url: '/health/ready' });

    expect(response.statusCode).toBe(503);
    expect(response.json()).toEqual(report);
  });
});

/** Phase 6 (`plan.md` §9): the Prometheus-compatible scrape endpoint (US-MON-01's own AC). */
describe('/metrics endpoint', () => {
  let server: FastifyInstance;

  afterEach(async () => {
    await server.close();
  });

  it('serves the current snapshot verbatim, with the Prometheus text-exposition content type', async () => {
    const snapshot = '# HELP mla_forwarded_total total\n# TYPE mla_forwarded_total counter\nmla_forwarded_total{event_type="QUOTE"} 1\n';
    server = createHttpServer(
      providerReporting({ status: 'UP', service: 'cch-mla', kafka: 'UP', piiSecret: 'UP' }),
      buildMetrics(snapshot),
    );

    const response = await server.inject({ method: 'GET', url: '/metrics' });

    expect(response.statusCode).toBe(200);
    expect(response.headers['content-type']).toBe('text/plain; version=0.0.4; charset=utf-8');
    expect(response.body).toBe(snapshot);
  });

  it('reports 500, not a crash, if the registry itself fails to render', async () => {
    const metrics = buildMetrics();
    metrics.render.mockRejectedValueOnce(new Error('registry corrupted'));
    server = createHttpServer(providerReporting({ status: 'UP', service: 'cch-mla', kafka: 'UP', piiSecret: 'UP' }), metrics);

    const response = await server.inject({ method: 'GET', url: '/metrics' });

    expect(response.statusCode).toBe(500);
    expect(response.json()).toEqual({ error: 'registry corrupted' });
  });
});
