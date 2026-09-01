// SPDX-License-Identifier: Apache-2.0
import Fastify, { type FastifyInstance } from 'fastify';
import type { HealthProvider } from '../interfaces/health.interface';

/**
 * The HTTP surface exists for liveness and readiness probes only - all payment
 * traffic arrives over Kafka, never HTTP.
 *
 * The health decisions themselves are pure functions in `services/`; this
 * adapter is handed the resulting provider at the composition root, so
 * `clients/` never imports `services/` (engineering-rules.md §2.1).
 */

const HTTP_OK = 200;
const HTTP_SERVICE_UNAVAILABLE = 503;

export const createHttpServer = (health: HealthProvider): FastifyInstance => {
  const fastify = Fastify({ logger: false });

  fastify.get('/health/live', (_request, reply) => {
    reply.status(HTTP_OK).send(health.liveness());
  });

  fastify.get('/health/ready', (_request, reply) => {
    const report = health.readiness();
    reply.status(report.status === 'UP' ? HTTP_OK : HTTP_SERVICE_UNAVAILABLE).send(report);
  });

  return fastify;
};
