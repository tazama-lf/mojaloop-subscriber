// SPDX-License-Identifier: Apache-2.0
import { setTimeout as sleep } from 'node:timers/promises';
import type { FastifyInstance } from 'fastify';
import type { EventEnvelope } from '../../src/interfaces/event-envelope.interface';
import { controlState } from './state';
import { validate } from './validator';
import type { Recorder } from './recorder';
import type { ControlRequest } from './types';

const TIMEOUT_HANG_MS = 2 ** 31 - 1; // effectively "never" - the caller's own client timeout must fire

/**
 * The four business endpoints (US-MLA-06's routing table) plus the fault
 * control plane. A test double, never a re-implementation
 * (environment-simulation.md §3.2): every route below either validates and
 * records, or fails on command - it never translates, correlates or
 * accumulates transaction state.
 */
export function registerBusinessRoutes(app: FastifyInstance, recorder: Recorder): void {
  const businessRoute = (path: string): void => {
    app.post(path, async (request, reply) => {
      const fault = controlState.next();
      if (fault !== undefined) {
        if (fault.mode === 'timeout') {
          await sleep(TIMEOUT_HANG_MS);
          return; // unreachable in practice - the caller's client times out first
        }
        const status = fault.mode === '503' ? 503 : fault.mode === '500' ? 500 : fault.code;
        await reply.status(status).send({ error: `ppa-stub fault injection: ${fault.mode}` });
        return;
      }

      const result = validate(request.body);
      if (!result.valid) {
        await reply.status(400).send({ error: 'schema validation failed', details: result.errors });
        return;
      }

      recorder.record(request.body as EventEnvelope);
      await reply.status(200).send({ status: 'accepted' });
    });
  };

  businessRoute('/QUOTES');
  businessRoute('/FXQUOTES');
  businessRoute('/TRANSFERS');
  businessRoute('/FXTRANSFERS');
}

export function registerControlRoutes(app: FastifyInstance, recorder: Recorder): void {
  app.post('/control', async (request, reply) => {
    const body = request.body as ControlRequest;
    controlState.set(body);
    await reply.status(200).send(controlState.status());
  });

  app.get('/control', async (_request, reply) => {
    await reply.status(200).send(controlState.status());
  });

  // Not part of the environment-simulation.md §3.2 contract itself - a
  // convenience for golden-file automation (tools/golden/run-golden.ts) so
  // one long-lived stub process can serve several successive feeds without
  // a restart between them.
  app.post('/control/reset', async (_request, reply) => {
    controlState.set({ mode: 'ok' });
    recorder.reset();
    await reply.status(200).send({ status: 'reset' });
  });
}

export function registerHealthRoutes(app: FastifyInstance): void {
  app.get('/health/live', async (_request, reply) => {
    await reply.status(200).send({ status: 'UP' });
  });
  app.get('/health/ready', async (_request, reply) => {
    // Mirrors the business endpoints' own fault state (qa-review-findings.md
    // F-05) - a real PPA that is down fails its health check the same way
    // it fails everything else, and the breaker's probe-gated reprobe path
    // has nothing real to distinguish "tripped" from "not" against otherwise.
    const status = controlState.isFaulted() ? 503 : 200;
    await reply.status(status).send({ status: status === 200 ? 'UP' : 'DOWN' });
  });
}
