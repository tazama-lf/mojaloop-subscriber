// SPDX-License-Identifier: Apache-2.0
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { print } from '../lib/print';

/**
 * Process and infrastructure control for the unattended scenario run
 * (`run-all.ts`) — `plan.md` §10's exit criterion: "every scenario in the
 * Phase 1 library passes, unattended, in CI, from a cold start."
 *
 * **Everything here exists because "from a cold start" is a real clause, not
 * a formality.** A developer's machine already has certs, DFSP keys, a PII
 * secret, a running broker with a 12-partition topic, and a compiled build;
 * a CI runner has none of them, and every one of those is a way the suite
 * can pass locally and fail there. So this module creates each of them and
 * is explicit about which are safe to reuse and which must be rebuilt.
 *
 * **Process identity is by owned port, never by name pattern.** Phase 7 item
 * #5 nearly SIGKILLed an unrelated Tazama container process because
 * `pgrep -f 'build/index.js'` matched it — this machine runs ~41 such
 * processes. Every process this module starts, it holds the handle to; it
 * never searches for one by name.
 */

export const REPO_ROOT = join(__dirname, '..', '..');

/**
 * Every endpoint is env-derived, never hardcoded to localhost. The suite has
 * to run unchanged in three places with different topologies - this machine's
 * warm harness, a throwaway container with its own broker on non-conflicting
 * ports, and eventually a CI runner - and a hardcoded `localhost:19092` is
 * the single thing most likely to make it pass here and fail there.
 */
const BROKER_CONTAINER = process.env.REDPANDA_CONTAINER ?? 'cch-mla-redpanda';
const BROKER_ADDRESS = (process.env.KAFKA_BROKERS ?? 'localhost:19092').split(',')[0] ?? 'localhost:19092';
const BROKER_HOST = BROKER_ADDRESS.split(':')[0] ?? 'localhost';
const BROKER_PORT = Number(BROKER_ADDRESS.split(':')[1] ?? '19092');
const TOPIC = process.env.KAFKA_AUDIT_TOPIC ?? 'topic-event-audit';
const PARTITIONS = Number(process.env.KAFKA_PARTITIONS ?? '12');
const STUB_CONTROL_PORT = Number(process.env.PPA_STUB_CONTROL_PORT ?? '4001');
const STUB_CONTROL_URL = process.env.PPA_STUB_CONTROL_URL ?? `http://localhost:${String(STUB_CONTROL_PORT)}`;

/** Every DFSP id that appears as an `fspiop-source` in the capture set. `--resign` needs a key per id. */
export const DFSP_IDS = [
  'test-zmw-dfsp',
  'test-egp-dfsp',
  'test-mwk-dfsp',
  'test-kes-dfsp',
  'hub-region-stg',
  'test-fxp',
  'test-mur-dfsp',
  'test-etb-dfsp',
  'test-rwf-dfsp',
  'test-ugx-dfsp',
  'hub-ug-stg',
  'hub-zm-stg',
  'hub-rw-stg',
  'hub-mw-stg',
  'hub-mu-stg',
  'hub-ke-stg',
  'test-fxp2',
  'hub-et-stg',
  'hub-eg-stg',
];

function run(command: string, args: string[], allowFailure = false): string {
  try {
    return execFileSync(command, args, { cwd: REPO_ROOT, encoding: 'utf-8', stdio: ['ignore', 'pipe', 'pipe'] });
  } catch (error: unknown) {
    if (allowFailure) return '';
    throw new Error(`${command} ${args.join(' ')} failed: ${error instanceof Error ? error.message : String(error)}`);
  }
}

/** `docker compose` (space) fails silently in some environments; the standalone binary is what actually works here. */
function composeBinary(): { command: string; prefix: string[] } {
  const local = join(process.env.HOME ?? '', '.local', 'bin', 'docker-compose');
  if (existsSync(local)) return { command: local, prefix: [] };
  return { command: 'docker', prefix: ['compose'] };
}

async function waitForPort(port: number, timeoutMs: number, label: string): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      execFileSync('bash', ['-c', `cat < /dev/null > /dev/tcp/${BROKER_HOST}/${String(port)}`], { stdio: 'ignore' });
      return;
    } catch {
      await sleep(500);
    }
  }
  throw new Error(`${label} did not open port ${String(port)} within ${String(timeoutMs)}ms`);
}

async function waitForHttp(url: string, timeoutMs: number, label: string): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(url);
      if (response.ok) return;
    } catch {
      /* not up yet - retried below until the deadline, never swallowed permanently */
    }
    await sleep(500);
  }
  throw new Error(`${label} did not become healthy at ${url} within ${String(timeoutMs)}ms`);
}

/**
 * Creates the credential material the pipeline refuses to start without.
 * Each is generated only when absent: these are deterministic local test
 * artefacts, and regenerating the PII secret mid-suite would change every
 * token the golden comparisons depend on.
 */
export function bootstrapCredentials(): void {
  if (!existsSync(join(REPO_ROOT, 'tools', 'ppa-stub', 'certs', 'server.crt'))) {
    print('  generating mTLS certs');
    run('bash', ['tools/ppa-stub/scripts/generate-certs.sh']);
  }
  if (!existsSync(join(REPO_ROOT, 'tools', 'pii-secret', 'generated', 'local.secret'))) {
    print('  generating PII secret');
    run('npx', ['ts-node', '--project', 'tools/tsconfig.json', 'tools/pii-secret/generate-secret.ts']);
  }
  const storeDir = join(REPO_ROOT, 'tools', 'dfsp-keys', 'store');
  if (!existsSync(storeDir)) mkdirSync(storeDir, { recursive: true });
  const missing = DFSP_IDS.filter((id) => !existsSync(join(storeDir, `${id}.pem`)));
  if (missing.length > 0) {
    print(`  generating ${String(missing.length)} DFSP keypair(s)`);
    for (const id of missing) {
      run('npx', ['ts-node', '--project', 'tools/tsconfig.json', 'tools/dfsp-keys/generate-keys.ts', id]);
    }
  }
}

export async function startBroker(): Promise<void> {
  const { command, prefix } = composeBinary();
  run(command, [...prefix, '-f', 'docker-compose.dev.yml', 'up', '-d'], true);
  await waitForPort(BROKER_PORT, 90_000, 'redpanda');
  // Idempotent: a topic that already exists at the right partition count is fine.
  run('docker', ['exec', BROKER_CONTAINER, 'rpk', 'topic', 'create', TOPIC, '-p', String(PARTITIONS)], true);
}

export function restartBroker(): void {
  run('docker', ['restart', BROKER_CONTAINER]);
}

export async function waitBrokerReady(): Promise<void> {
  await waitForPort(BROKER_PORT, 90_000, 'redpanda');
}

/** Broker-side lag across the whole group. The authority on quiescence - a dead member's partitions are invisible to any surviving instance's own `/metrics` until the session timeout expires (Phase 7 item #4). */
export function groupLag(groupId: string): number {
  const out = run('docker', ['exec', BROKER_CONTAINER, 'rpk', 'group', 'describe', groupId], true);
  const match = /^TOTAL-LAG\s+(\d+)/m.exec(out);
  return match?.[1] === undefined ? Number.NaN : Number(match[1]);
}

export function groupMembers(groupId: string): number {
  const out = run('docker', ['exec', BROKER_CONTAINER, 'rpk', 'group', 'describe', groupId], true);
  const match = /^MEMBERS\s+(\d+)/m.exec(out);
  return match?.[1] === undefined ? 0 : Number(match[1]);
}

/** Sum of LOG-END-OFFSET across partitions - what actually reached the broker, the only honest denominator for a loss check. */
export function topicEndOffset(groupId: string): number {
  const out = run('docker', ['exec', BROKER_CONTAINER, 'rpk', 'group', 'describe', groupId], true);
  let total = 0;
  for (const line of out.split('\n')) {
    const cols = line.trim().split(/\s+/);
    if (cols.length > 6 && cols[0] === TOPIC) total += Number(cols[4]);
  }
  return total;
}

export interface ManagedProcess {
  name: string;
  child: ChildProcess;
  port: number;
}

interface SpawnSpec {
  name: string;
  command: string;
  args: string[];
  env: NodeJS.ProcessEnv;
  port: number;
}

function spawnProcess(spec: SpawnSpec): ManagedProcess {
  const child = spawn(spec.command, spec.args, {
    cwd: REPO_ROOT,
    env: { ...process.env, ...spec.env },
    stdio: ['ignore', 'pipe', 'pipe'],
    detached: false,
  });
  // Drained, not inherited: an unread pipe fills its buffer and blocks the
  // child once it has logged enough - which under a 500-record feed it will.
  child.stdout.resume();
  child.stderr.resume();
  return { name: spec.name, child, port: spec.port };
}

export async function startStub(): Promise<ManagedProcess> {
  const proc = spawnProcess({
    name: 'ppa-stub',
    command: 'npx',
    args: ['ts-node', '--project', 'tools/tsconfig.json', '-r', 'dotenv/config', 'tools/ppa-stub/index.ts'],
    env: { LOG_PRETTY: 'false' },
    port: STUB_CONTROL_PORT,
  });
  await waitForHttp(`${STUB_CONTROL_URL}/health/live`, 60_000, 'ppa-stub');
  return proc;
}

/** Starts a compiled MLA. Compiled, not `ts-node`: the scenarios measure the service, and ts-node's own startup and transpile cost would be attributed to it. */
export async function startMla(port: number, extraEnv: NodeJS.ProcessEnv = {}): Promise<ManagedProcess> {
  const proc = spawnProcess({
    name: `mla:${String(port)}`,
    command: 'node',
    args: ['-r', 'dotenv/config', 'build/index.js'],
    env: { PORT: String(port), LOG_PRETTY: 'false', ...extraEnv },
    port,
  });
  await waitForHttp(`http://localhost:${String(port)}/health/ready`, 60_000, `mla on ${String(port)}`);
  return proc;
}

/** SIGKILL, by held handle - never a name lookup. See this module's header for why that distinction is load-bearing here. */
export function killProcess(proc: ManagedProcess): void {
  if (proc.child.pid !== undefined && proc.child.exitCode === null) proc.child.kill('SIGKILL');
}

export async function stopAll(procs: ManagedProcess[]): Promise<void> {
  for (const proc of procs) killProcess(proc);
  await sleep(1000);
}

export async function resetStub(): Promise<void> {
  await fetch(`${STUB_CONTROL_URL}/control/reset`, { method: 'POST' });
}

/** Sets a fault mode WITHOUT clearing the recorder - `/control/reset` wipes received.jsonl, which would destroy the evidence a scenario is about to assert on. */
export async function setFault(body: Record<string, unknown>): Promise<void> {
  await fetch(`${STUB_CONTROL_URL}/control`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
}

export function receivedEnvelopes(): Array<{ id: string; msgType: string }> {
  const path = join(REPO_ROOT, 'tools', 'ppa-stub', 'output', 'received.jsonl');
  if (!existsSync(path)) return [];
  return readFileSync(path, 'utf-8')
    .split('\n')
    .filter((line) => line.trim() !== '')
    .map((line) => JSON.parse(line) as { id: string; msgType: string });
}

/** The identity of a delivered envelope. `id` alone is NOT unique - one business object yields a `request` and a `callback` sharing it (core-knowledge.md §5). */
export const envelopeKey = (envelope: { id: string; msgType: string }): string => `${envelope.id}|${envelope.msgType}`;

/**
 * Waits until the group has fully caught up and stayed caught up. Requires
 * consecutive zero readings rather than one: a single `lag=0` can be read in
 * the gap between a feed finishing and the consumer noticing it, which is
 * exactly the false "drained" that produced a wrong result in item #4.
 */
export async function waitQuiescent(groupId: string, timeoutMs = 180_000, consecutiveZeroes = 3): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  let zeroes = 0;
  while (Date.now() < deadline) {
    const lag = groupLag(groupId);
    zeroes = lag === 0 ? zeroes + 1 : 0;
    if (zeroes >= consecutiveZeroes) return true;
    await sleep(2000);
  }
  return false;
}
