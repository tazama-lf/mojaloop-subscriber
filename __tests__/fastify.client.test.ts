// SPDX-License-Identifier: Apache-2.0
import type { FastifyInstance } from 'fastify';
import { createHttpServer } from '../src/clients/fastify.client';
import type { HealthProvider, ReadinessReport } from '../src/interfaces/health.interface';

/**
 * The HTTP contract the orchestrator reads: a readiness report that says DOWN
 * must arrive as a 503, or an instance that cannot consume stays in rotation.
 */

const providerReporting = (readiness: ReadinessReport): HealthProvider => ({
  liveness: () => ({ status: 'UP', service: 'cch-mla' }),
  readiness: () => readiness,
});

describe('health endpoints', () => {
  let server: FastifyInstance;

  afterEach(async () => {
    await server.close();
  });

  it('serves liveness as 200 regardless of consumer state', async () => {
    server = createHttpServer(providerReporting({ status: 'DOWN', service: 'cch-mla', kafka: 'DOWN', piiSecret: 'UP' }));

    const response = await server.inject({ method: 'GET', url: '/health/live' });

    expect(response.statusCode).toBe(200);
    expect(response.json()).toEqual({ status: 'UP', service: 'cch-mla' });
  });

  it('serves readiness as 200 when the report is UP', async () => {
    const report: ReadinessReport = { status: 'UP', service: 'cch-mla', kafka: 'DISABLED', piiSecret: 'UP' };
    server = createHttpServer(providerReporting(report));

    const response = await server.inject({ method: 'GET', url: '/health/ready' });

    expect(response.statusCode).toBe(200);
    expect(response.json()).toEqual(report);
  });

  it('serves readiness as 503 when the report is DOWN', async () => {
    const report: ReadinessReport = { status: 'DOWN', service: 'cch-mla', kafka: 'DOWN', piiSecret: 'UP' };
    server = createHttpServer(providerReporting(report));

    const response = await server.inject({ method: 'GET', url: '/health/ready' });

    expect(response.statusCode).toBe(503);
    expect(response.json()).toEqual(report);
  });

  it('serves readiness as 503 when only the PII secret is down - kafka healthy is not enough (US-PII-02)', async () => {
    const report: ReadinessReport = { status: 'DOWN', service: 'cch-mla', kafka: 'UP', piiSecret: 'DOWN' };
    server = createHttpServer(providerReporting(report));

    const response = await server.inject({ method: 'GET', url: '/health/ready' });

    expect(response.statusCode).toBe(503);
    expect(response.json()).toEqual(report);
  });
});
