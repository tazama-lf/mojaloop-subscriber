#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { execFileSync } from 'node:child_process';
import { setTimeout as sleep } from 'node:timers/promises';
import { scenarios, type Scenario, type ScenarioExpectation } from './scenarios';
import { sumFamily, sumByLabel } from '../load-test/metrics-snapshot';
import {
  REPO_ROOT,
  bootstrapCredentials,
  startBroker,
  restartBroker,
  waitBrokerReady,
  startStub,
  startMla,
  killProcess,
  stopAll,
  resetStub,
  setFault,
  waitQuiescent,
  topicEndOffset,
  groupMembers,
  receivedEnvelopes,
  envelopeKey,
  type ManagedProcess,
} from './harness';
import { print, printError } from '../lib/print';

/**
 * `plan.md` §10's exit criterion, as one command with one exit code:
 * **every scenario in the Phase 1 library passes, unattended, from a cold
 * start.**
 *
 * "Unattended" is the operative word. Before this, every scenario was a
 * *setup* step - `npm run scenario -- <name>` produced records or POSTed a
 * fault mode and returned 0 no matter what happened downstream, with a human
 * expected to read logs and decide. Nothing could pass or fail. This runner
 * supplies the missing half: it drives each scenario, waits for the pipeline
 * to go quiet, and asserts the observed outcome against the scenario's own
 * `expect` block.
 *
 * **Every scenario runs before anything exits**, and the exit code is
 * computed at the end. Bailing on the first failure would report one broken
 * scenario and hide the state of the other fourteen - the opposite of what a
 * regression sweep is for.
 *
 * **What this does NOT claim.** Passing here proves "unattended, from a cold
 * start" on whatever machine it ran on. It does not prove "in CI" - that
 * clause needs an actual pipeline observed on a real runner, which is a
 * separate piece of evidence this tool cannot produce (see `plan.md` §10).
 *
 * Usage:
 *   npm run scenario:all
 *   npm run scenario:all -- --only corrupt-record --keep-up
 */

const GROUP_ID = process.env.KAFKA_GROUP_ID ?? 'cch-mla-ingestion';
const MLA_PORT = Number(process.env.PORT ?? '3001');
const MLA_PORT_B = MLA_PORT + 1;
const metricsUrl = (port: number): string => `http://localhost:${String(port)}/metrics`;

interface Args {
  only?: string;
  keepUp: boolean;
  skipBuild: boolean;
}

function parseArgs(argv: string[]): Args {
  const args: Args = { keepUp: false, skipBuild: false };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--only') {
      i += 1;
      args.only = argv[i];
    } else if (arg === '--keep-up') args.keepUp = true;
    else if (arg === '--skip-build') args.skipBuild = true;
    else throw new Error(`Unrecognised argument: ${String(arg)}`);
  }
  return args;
}

interface Counters {
  forwarded: number;
  skipped: Record<string, number>;
  rejected: Record<string, number>;
  alerts: Record<string, number>;
  outcomes: Record<string, number>;
}

async function readCounters(port: number): Promise<Counters> {
  const text = await (await fetch(metricsUrl(port))).text();
  return {
    forwarded: sumFamily(text, 'mla_forwarded_total'),
    skipped: sumByLabel(text, 'mla_skipped_total', 'reason'),
    rejected: sumByLabel(text, 'mla_rejected_total', 'reason'),
    alerts: sumByLabel(text, 'mla_alerts_total', 'type'),
    outcomes: sumByLabel(text, 'mla_ppa_delivery_outcomes_total', 'outcome'),
  };
}

const totalOf = (map: Record<string, number>): number => Object.values(map).reduce((s, v) => s + v, 0);
const deltaMap = (before: Record<string, number>, after: Record<string, number>): Record<string, number> => {
  const out: Record<string, number> = {};
  for (const key of new Set([...Object.keys(before), ...Object.keys(after)])) {
    out[key] = (after[key] ?? 0) - (before[key] ?? 0);
  }
  return out;
};

/** Runs the feeder and returns how many records it actually produced, read from its own output rather than assumed. */
function feed(feederArgs: string[]): number {
  const out = execFileSync(
    'npx',
    ['ts-node', '--project', 'tools/tsconfig.json', '-r', 'dotenv/config', 'tools/capture-feeder/index.ts', ...feederArgs],
    { cwd: REPO_ROOT, encoding: 'utf-8', stdio: ['ignore', 'pipe', 'pipe'] },
  );
  let fed = 0;
  for (const match of out.matchAll(/^Fed (\d+) record\(s\)/gm)) fed += Number(match[1]);
  return fed;
}

/** Compares observed deltas against the scenario's stated floors. Collects every failure rather than returning on the first, so one run reports the whole picture. */
function checkExpectation(fed: number, before: Counters, after: Counters, expect: ScenarioExpectation): string[] {
  const problems: string[] = [];
  const skipped = deltaMap(before.skipped, after.skipped);
  const rejected = deltaMap(before.rejected, after.rejected);
  const alerts = deltaMap(before.alerts, after.alerts);
  const outcomes = deltaMap(before.outcomes, after.outcomes);
  const accounted = after.forwarded - before.forwarded + totalOf(skipped) + totalOf(rejected);

  if (expect.accountsForAll !== false && accounted !== fed) {
    problems.push(`accounted for ${String(accounted)} of ${String(fed)} record(s) fed - every record must land in exactly one bucket`);
  }
  const floors: Array<[string, Record<string, number> | undefined, Record<string, number>]> = [
    ['skipped', expect.minSkipped, skipped],
    ['rejected', expect.minRejected, rejected],
    ['alert', expect.minAlerts, alerts],
    ['outcome', expect.minOutcomes, outcomes],
  ];
  for (const [label, wanted, observed] of floors) {
    for (const [key, min] of Object.entries(wanted ?? {})) {
      const got = observed[key] ?? 0;
      if (got < min) problems.push(`${label}{${key}} = ${String(got)}, expected at least ${String(min)}`);
    }
  }
  if (expect.minDelivered !== undefined && receivedEnvelopes().length < expect.minDelivered) {
    problems.push(`ppa-stub holds ${String(receivedEnvelopes().length)} envelope(s), expected at least ${String(expect.minDelivered)}`);
  }
  return problems;
}

async function runStandardScenario(scenario: Scenario): Promise<string[]> {
  if (scenario.stubControl !== undefined) await setFault(scenario.stubControl);
  const before = await readCounters(MLA_PORT);
  const fed = feed(scenario.feederArgs ?? []);
  if (scenario.clearFaultAfterFeed === true) {
    // Let the fault actually bite (retries, parking) before clearing it, then
    // give the breaker's own reprobe time to drain what it parked.
    await sleep(20_000);
    await setFault({ mode: 'ok' });
  }
  if (!(await waitQuiescent(GROUP_ID))) return ['pipeline never went quiet - consumer lag did not reach zero'];
  await sleep(3000);
  const after = await readCounters(MLA_PORT);
  return checkExpectation(fed, before, after, scenario.expect ?? {});
}

/** broker-restart: loss is measured against the BROKER, which is the only denominator that separates "the feeder failed to produce" from "MLA lost a record". */
async function runBrokerRestart(): Promise<string[]> {
  const before = await readCounters(MLA_PORT);
  const endBefore = topicEndOffset(GROUP_ID);
  const fed = feed(['--file', '__tests__/fixtures/DRPP_Kafka_E2E_Pack/raw_topic_slice_partition2.json']);
  restartBroker();
  await waitBrokerReady();
  if (!(await waitQuiescent(GROUP_ID, 240_000))) return ['consumer lag did not return to zero after the broker restart'];
  await sleep(3000);
  const after = await readCounters(MLA_PORT);
  const produced = topicEndOffset(GROUP_ID) - endBefore;
  const accounted =
    after.forwarded -
    before.forwarded +
    totalOf(deltaMap(before.skipped, after.skipped)) +
    totalOf(deltaMap(before.rejected, after.rejected));
  const problems: string[] = [];
  if (produced < fed) problems.push(`only ${String(produced)} of ${String(fed)} fed record(s) reached the broker`);
  if (accounted !== produced) {
    problems.push(
      `MLA accounted for ${String(accounted)} of the ${String(produced)} record(s) that reached the broker - records lost across the restart`,
    );
  }
  return problems;
}

/** mla-restart: MLA counters reset with the process, so the ppa-stub envelope set is the only surviving ground truth. */
async function runMlaRestart(mla: { current: ManagedProcess }): Promise<string[]> {
  await resetStub();
  const fedFirst = feed(['--file', '__tests__/fixtures/raw_export_500/raw_export_500.json', '--resign', '0-499', '--tps', '25']);
  if (fedFirst === 0) return ['feeder produced nothing'];
  await waitQuiescent(GROUP_ID, 240_000);
  const expected = new Set(receivedEnvelopes().map(envelopeKey));

  // Second identical pass, killed mid-flight: the same input must still arrive in full.
  await resetStub();
  killProcess(mla.current);
  await sleep(2000);
  feed(['--file', '__tests__/fixtures/raw_export_500/raw_export_500.json', '--resign', '0-499', '--tps', '25']);
  mla.current = await startMla(MLA_PORT);
  if (!(await waitQuiescent(GROUP_ID, 240_000))) return ['consumer lag did not return to zero after the MLA restart'];
  await sleep(3000);
  const got = new Set(receivedEnvelopes().map(envelopeKey));
  const missing = [...expected].filter((k) => !got.has(k));
  return missing.length === 0 ? [] : [`${String(missing.length)} envelope(s) never arrived after the SIGKILL + restart - records lost`];
}

/** two-mla-instances: a second instance must take a real share, and the delivered set must be identical to the single-instance baseline - no duplicates, no gaps. */
async function runTwoInstances(): Promise<string[]> {
  await resetStub();
  const fixture = ['--file', '__tests__/fixtures/raw_export_500/raw_export_500.json', '--resign', '0-499', '--tps', '125'];
  feed(fixture);
  await waitQuiescent(GROUP_ID, 240_000);
  const baseline = new Set(receivedEnvelopes().map(envelopeKey));

  const second = await startMla(MLA_PORT_B);
  const problems: string[] = [];
  try {
    for (let i = 0; i < 30 && groupMembers(GROUP_ID) < 2; i += 1) await sleep(2000);
    if (groupMembers(GROUP_ID) < 2) return ['the second instance never joined the consumer group'];
    const beforeA = await readCounters(MLA_PORT);
    const beforeB = await readCounters(MLA_PORT_B);
    await resetStub();
    feed(fixture);
    if (!(await waitQuiescent(GROUP_ID, 240_000))) return ['consumer lag did not return to zero with two instances'];
    await sleep(3000);
    const afterA = await readCounters(MLA_PORT);
    const afterB = await readCounters(MLA_PORT_B);
    const deltaA = afterA.forwarded - beforeA.forwarded;
    const deltaB = afterB.forwarded - beforeB.forwarded;
    if (deltaA === 0 || deltaB === 0) {
      problems.push(
        `work was not distributed: instance A forwarded ${String(deltaA)}, instance B forwarded ${String(deltaB)} - one instance was idle`,
      );
    }
    const delivered = receivedEnvelopes().map(envelopeKey);
    const counts = new Map<string, number>();
    delivered.forEach((k) => counts.set(k, (counts.get(k) ?? 0) + 1));
    const dups = [...counts].filter(([, n]) => n > 1);
    const missing = [...baseline].filter((k) => !counts.has(k));
    if (dups.length > 0) problems.push(`${String(dups.length)} envelope(s) double-processed across the two instances`);
    if (missing.length > 0) problems.push(`${String(missing.length)} envelope(s) missing versus the single-instance baseline`);
  } finally {
    killProcess(second);
    await sleep(3000);
  }
  return problems;
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const selected = args.only === undefined ? scenarios : scenarios.filter((s) => s.name === args.only);
  if (selected.length === 0) throw new Error(`Unknown scenario "${String(args.only)}"`);

  print('=== cold start ===');
  bootstrapCredentials();
  if (!args.skipBuild) {
    print('  building');
    execFileSync('npm', ['run', 'build'], { cwd: REPO_ROOT, stdio: 'ignore' });
  }
  print('  starting broker');
  await startBroker();
  print('  starting ppa-stub');
  const stub = await startStub();
  print('  starting MLA');
  const mla = { current: await startMla(MLA_PORT) };
  print(`\n=== running ${String(selected.length)} scenario(s) ===`);

  const results: Array<{ name: string; problems: string[] }> = [];
  try {
    for (const scenario of selected) {
      process.stdout.write(`  ${scenario.name.padEnd(22)} `);
      await resetStub();
      let problems: string[];
      try {
        if (scenario.name === 'broker-restart') problems = await runBrokerRestart();
        else if (scenario.name === 'mla-restart') problems = await runMlaRestart(mla);
        else if (scenario.name === 'two-mla-instances') problems = await runTwoInstances();
        else problems = await runStandardScenario(scenario);
      } catch (error: unknown) {
        problems = [`threw: ${error instanceof Error ? error.message : String(error)}`];
      }
      await setFault({ mode: 'ok' });
      results.push({ name: scenario.name, problems });
      print(problems.length === 0 ? 'PASS' : 'FAIL');
    }
  } finally {
    if (!args.keepUp) await stopAll([mla.current, stub]);
  }

  const failed = results.filter((r) => r.problems.length > 0);
  print('');
  if (failed.length > 0) {
    printError(`${String(failed.length)} of ${String(results.length)} scenario(s) FAILED:`);
    for (const result of failed) {
      printError(`  ${result.name}`);
      result.problems.forEach((p) => {
        printError(`    - ${p}`);
      });
    }
    process.exitCode = 1;
    return;
  }
  print(`All ${String(results.length)} scenarios passed, unattended, from a cold start.`);
}

main().catch((error: unknown) => {
  printError(`scenario:all failed: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`);
  process.exitCode = 1;
});
