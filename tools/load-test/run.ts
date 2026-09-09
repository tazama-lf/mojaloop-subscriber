#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { writeFileSync, mkdirSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fetchSnapshot, deltaBuckets, meetsBudget, type Snapshot } from './metrics-snapshot';
import { print, printError } from '../lib/print';

/**
 * `tools/load-test` — the observation half of `plan.md` §10's third Phase 7
 * item: "sustained load via `--loop`, measured against 25 TPS sustained /
 * 125 TPS peak, with ack latency against the 200 ms p95 budget"
 * (US-PERF-01).
 *
 * **Deliberately measures only; it does not generate load.** The feed is
 * `capture-feeder --tps`, run alongside this. Keeping them separate is what
 * makes the peak/step-down shape expressible at all - one observation
 * window can span a 125 TPS burst followed by a 25 TPS tail without this
 * tool needing to know how the feeder was driven, and a run can be observed
 * after the fact by pointing it at a still-running instance.
 *
 * **It reads MLA's own Phase 6 instrumentation rather than timing anything
 * itself** (`metrics-snapshot.ts`'s own note): `mla_ack_latency_ms` is the
 * live-verified authority on ack latency, and a second stopwatch here would
 * measure the harness instead of the service.
 *
 * Usage:
 *   npm run loadtest -- --duration 1800 --label sustained-25tps
 *   npm run loadtest -- --duration 300 --budget-ms 200 --label peak-125tps
 */

const DEFAULT_METRICS_URL = `http://localhost:${process.env.PORT ?? '3001'}/metrics`;
const DEFAULT_BUDGET_MS = 200;
const DEFAULT_QUANTILE = 0.95;
const DEFAULT_INTERVAL_S = 5;
const REPORT_DIR = join(__dirname, 'reports');
const MS_PER_SECOND = 1000;

interface Args {
  durationS: number;
  intervalS: number;
  budgetMs: number;
  quantile: number;
  metricsUrl: string;
  label: string;
  /**
   * Refuse a verdict below this many ack-latency samples. A budget "met" on
   * three samples is not evidence, and silently reporting PASS on one would
   * be exactly the overclaim `engineering-rules.md` §11 forbids.
   */
  minSamples: number;
}

function parseArgs(argv: string[]): Args {
  const args: Args = {
    durationS: 60,
    intervalS: DEFAULT_INTERVAL_S,
    budgetMs: DEFAULT_BUDGET_MS,
    quantile: DEFAULT_QUANTILE,
    metricsUrl: DEFAULT_METRICS_URL,
    label: 'unlabelled',
    minSamples: 100,
  };
  let i = 0;
  const next = (flag: string): string => {
    i += 1;
    const value = argv[i];
    if (value === undefined) throw new Error(`${flag} requires a value`);
    return value;
  };
  const numeric = (flag: string): number => {
    const value = Number(next(flag));
    if (!Number.isFinite(value) || value <= 0) throw new Error(`${flag} must be a positive number`);
    return value;
  };
  const handlers: Record<string, (flag: string) => void> = {
    '--duration': (f) => {
      args.durationS = numeric(f);
    },
    '--interval': (f) => {
      args.intervalS = numeric(f);
    },
    '--budget-ms': (f) => {
      args.budgetMs = numeric(f);
    },
    '--quantile': (f) => {
      args.quantile = numeric(f);
    },
    '--url': (f) => {
      args.metricsUrl = next(f);
    },
    '--label': (f) => {
      args.label = next(f);
    },
    '--min-samples': (f) => {
      args.minSamples = numeric(f);
    },
  };
  while (i < argv.length) {
    const arg = argv[i];
    if (arg === undefined) break;
    const handler = handlers[arg];
    if (handler === undefined) throw new Error(`Unrecognised argument: ${arg}`);
    handler(arg);
    i += 1;
  }
  return args;
}

const totalLag = (snapshot: Snapshot): number => Object.values(snapshot.lagByPartition).reduce((sum, v) => sum + v, 0);

interface Sample {
  elapsedS: number;
  forwarded: number;
  ackSamples: number;
  totalLag: number;
  maxPartitionLag: number;
}

function summarise(first: Snapshot, last: Snapshot, samples: Sample[], args: Args): boolean {
  const elapsedS = (last.at - first.at) / MS_PER_SECOND;
  const forwarded = last.forwardedTotal - first.forwardedTotal;
  const accountedFor = forwarded + (last.skippedTotal - first.skippedTotal) + (last.rejectedTotal - first.rejectedTotal);
  const buckets = deltaBuckets(first.ackLatencyBuckets, last.ackLatencyBuckets);
  const verdict = meetsBudget(buckets, args.budgetMs, args.quantile);
  const latencySum = last.ackLatencySum - first.ackLatencySum;

  const peakLag = Math.max(...samples.map((s) => s.totalLag), 0);
  const finalLag = totalLag(last);
  const failures = Object.entries(last.deliveryOutcomes)
    .filter(([outcome]) => outcome !== 'success')
    .map(([outcome, count]) => `${outcome}=${String(count - (first.deliveryOutcomes[outcome] ?? 0))}`);

  print('');
  print(`=== load test: ${args.label} ===`);
  print(`  window                ${elapsedS.toFixed(1)}s`);
  print(`  records accounted for ${String(accountedFor)} (forwarded ${String(forwarded)})`);
  print(`  achieved throughput   ${(accountedFor / elapsedS).toFixed(2)} records/s`);
  print(`  ack-latency samples   ${String(verdict.samples)}`);
  if (verdict.samples > 0) print(`  mean ack latency      ${(latencySum / verdict.samples).toFixed(2)} ms`);
  print(
    `  p${String(args.quantile * 100)} <= ${String(verdict.measuredAtMs)}ms   ${verdict.withinBudget}/${String(verdict.samples)} = ${(verdict.fraction * 100).toFixed(2)}%`,
  );
  print(`  peak consumer lag     ${String(peakLag)}`);
  print(`  final consumer lag    ${String(finalLag)}`);
  print(`  delivery failures     ${failures.length === 0 ? 'none' : failures.join(', ')}`);

  // Each clause is reported separately: a run can meet the latency budget and
  // still fail on unbounded lag or a delivery failure, and collapsing them
  // into one boolean would hide which one broke.
  const problems: string[] = [];
  if (verdict.samples < args.minSamples) {
    problems.push(
      `only ${String(verdict.samples)} ack-latency sample(s), below the --min-samples floor of ${String(args.minSamples)} - not enough to claim a p95`,
    );
  } else if (!verdict.meets) {
    problems.push(
      `p${String(args.quantile * 100)} exceeded the ${String(args.budgetMs)}ms budget (${(verdict.fraction * 100).toFixed(2)}% within, needs ${(args.quantile * 100).toFixed(0)}%)`,
    );
  }
  if (finalLag > 0) problems.push(`consumer lag did not return to zero (${String(finalLag)} remaining)`);
  if (failures.length > 0) problems.push(`delivery failures observed: ${failures.join(', ')}`);

  if (!existsSync(REPORT_DIR)) mkdirSync(REPORT_DIR, { recursive: true });
  const reportPath = join(REPORT_DIR, `${args.label}.json`);
  writeFileSync(
    reportPath,
    `${JSON.stringify({ label: args.label, elapsedS, accountedFor, forwarded, verdict, peakLag, finalLag, failures, samples }, null, 2)}\n`,
  );
  print(`  report                ${reportPath}`);

  if (problems.length > 0) {
    printError('');
    problems.forEach((p) => {
      printError(`  FAIL - ${p}`);
    });
    return false;
  }
  print('');
  print('  PASS - budget met, lag drained, no delivery failures.');
  return true;
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  print(`Observing ${args.metricsUrl} for ${String(args.durationS)}s (sampling every ${String(args.intervalS)}s)`);
  print(`Budget: p${String(args.quantile * 100)} <= ${String(args.budgetMs)}ms\n`);

  const first = await fetchSnapshot(args.metricsUrl);
  const samples: Sample[] = [];
  let last = first;
  const deadline = first.at + args.durationS * MS_PER_SECOND;

  while (Date.now() < deadline) {
    await sleep(Math.min(args.intervalS * MS_PER_SECOND, Math.max(0, deadline - Date.now())));
    last = await fetchSnapshot(args.metricsUrl);
    const lags = Object.values(last.lagByPartition);
    const sample: Sample = {
      elapsedS: Number(((last.at - first.at) / MS_PER_SECOND).toFixed(1)),
      forwarded: last.forwardedTotal - first.forwardedTotal,
      ackSamples: last.ackLatencyCount - first.ackLatencyCount,
      totalLag: totalLag(last),
      maxPartitionLag: lags.length === 0 ? 0 : Math.max(...lags),
    };
    samples.push(sample);
    print(
      `  t=${String(sample.elapsedS).padStart(6)}s  forwarded=${String(sample.forwarded).padStart(6)}  ack=${String(sample.ackSamples).padStart(6)}  lag=${String(sample.totalLag).padStart(6)}`,
    );
  }

  if (!summarise(first, last, samples, args)) process.exitCode = 1;
}

main().catch((error: unknown) => {
  printError(`load test failed: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`);
  process.exitCode = 1;
});
