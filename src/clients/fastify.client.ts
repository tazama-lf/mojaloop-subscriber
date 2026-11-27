// SPDX-License-Identifier: Apache-2.0
import Fastify, { type FastifyInstance } from 'fastify';
import type { HealthProvider } from '../interfaces/health.interface';
import type { Metrics } from '../interfaces/metrics.interface';

/** HTTP surface is for liveness/readiness probes and `/metrics` only - payment traffic still arrives over Kafka, never HTTP. */

const HTTP_OK = 200;
const HTTP_SERVICE_UNAVAILABLE = 503;
const HTTP_INTERNAL_SERVER_ERROR = 500;

export const createHttpServer = (health: HealthProvider, metrics: Metrics): FastifyInstance => {
  const fastify = Fastify({ logger: false });

  fastify.get('/health/live', (_request, reply) => {
    const report = health.liveness();
    reply.status(report.status === 'UP' ? HTTP_OK : HTTP_SERVICE_UNAVAILABLE).send(report);
  });

  fastify.get('/health/ready', (_request, reply) => {
    const report = health.readiness();
    reply.status(report.status === 'UP' ? HTTP_OK : HTTP_SERVICE_UNAVAILABLE).send(report);
  });

  fastify.get('/metrics', async (_request, reply) => {
    try {
      const snapshot = await metrics.render();
      reply.status(HTTP_OK).header('content-type', 'text/plain; version=0.0.4; charset=utf-8').send(snapshot);
    } catch (err) {
      // A rendering failure is this route's own problem, not a reason to
      // crash the process - an operator losing one scrape is far better
      // than losing the whole service over its own observability surface.
      reply.status(HTTP_INTERNAL_SERVER_ERROR).send({ error: err instanceof Error ? err.message : String(err) });
    }
  });

  return fastify;
};
