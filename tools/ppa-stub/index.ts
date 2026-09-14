#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import Fastify from 'fastify';
import { registerBusinessRoutes, registerControlRoutes, registerHealthRoutes } from './routes';
import { createRecorder } from './recorder';
import { print, printError } from '../lib/print';

/**
 * `ppa-stub` — the downstream double (plan.md §4; environment-simulation.md
 * §3.2). Two listeners, deliberately split:
 *
 * - The **business port** (`/QUOTES`, `/FXQUOTES`, `/TRANSFERS`,
 *   `/FXTRANSFERS`) speaks mTLS against a local self-signed CA - this is
 *   the path US-MLA-06's real delivery client will exercise, and the one
 *   the handshake-failure-as-transient path (US-MLA-06, R-22) needs to be
 *   real TLS to test.
 * - The **control/health port** (`/control`, `/health/live`,
 *   `/health/ready`) is plain HTTP. Fault-injection and health probing are
 *   test-harness and orchestration concerns, not MLA-authenticated traffic
 *   - the real PPA's own health endpoints are equally unauthenticated
 *   (core-knowledge.md §6.2). This split is also what keeps the exit
 *   criterion's plain `curl .../control` example (plan.md §4 / `continue -
 *   before harness.md` §6) working without a client cert.
 */

const DEFAULT_CONTROL_PORT = 4001;
const DEFAULT_MTLS_PORT = 4443;

// Deliberately PPA_STUB_CONTROL_PORT, not PPA_STUB_PORT: Kubernetes injects
// a same-named <SERVICE_NAME>_PORT env var (e.g. "tcp://10.96.x.x:4001") into
// every pod that can see a Service named `ppa-stub` - a bare PPA_STUB_PORT
// collides with that and silently becomes NaN when this reads it as a port
// number. Found running this as a real Kubernetes Service, not guessed
// (docs/deployment/local-deployment.md).
const CERT_DIR = process.env.PPA_STUB_CERT_DIR ?? join(__dirname, 'certs');
const CONTROL_PORT = Number(process.env.PPA_STUB_CONTROL_PORT ?? DEFAULT_CONTROL_PORT);
const MTLS_PORT = Number(process.env.PPA_STUB_MTLS_PORT ?? DEFAULT_MTLS_PORT);
const OUTPUT_PATH = process.env.PPA_STUB_OUTPUT ?? join(__dirname, 'output', 'received.jsonl');

async function main(): Promise<void> {
  const recorder = createRecorder(OUTPUT_PATH);

  const controlApp = Fastify({ logger: true });
  registerControlRoutes(controlApp, recorder);
  registerHealthRoutes(controlApp);
  await controlApp.listen({ port: CONTROL_PORT, host: '0.0.0.0' });
  print(`ppa-stub control/health listening on http://0.0.0.0:${CONTROL_PORT}`);

  const mtlsApp = Fastify({
    logger: true,
    https: {
      key: readFileSync(join(CERT_DIR, 'server.key')),
      cert: readFileSync(join(CERT_DIR, 'server.crt')),
      ca: readFileSync(join(CERT_DIR, 'ca.crt')),
      requestCert: true,
      rejectUnauthorized: true,
    },
  });
  registerBusinessRoutes(mtlsApp, recorder);
  await mtlsApp.listen({ port: MTLS_PORT, host: '0.0.0.0' });
  print(`ppa-stub business endpoints (mTLS) listening on https://0.0.0.0:${MTLS_PORT}`);
  print(`Recording accepted envelopes to ${OUTPUT_PATH}`);

  const shutdown = async (): Promise<void> => {
    await Promise.all([controlApp.close(), mtlsApp.close()]);
    process.exit(0);
  };
  process.on('SIGTERM', () => {
    shutdown().catch((error: unknown) => {
      printError(`shutdown failed: ${String(error)}`);
    });
  });
  process.on('SIGINT', () => {
    shutdown().catch((error: unknown) => {
      printError(`shutdown failed: ${String(error)}`);
    });
  });
}

main().catch((error: unknown) => {
  printError(`ppa-stub failed to start: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`);
  process.exitCode = 1;
});
