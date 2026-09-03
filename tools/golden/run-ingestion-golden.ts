#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { readFileSync, writeFileSync, existsSync, mkdirSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { loadRecords } from '../capture-feeder/load-records';
import { processRecord } from '../../src/services/ingestion.service';
import type { SkipReason } from '../../src/services/ingestion.service';
import type { EventType } from '../../src/interfaces/event-envelope.interface';
import { print, printError } from '../lib/print';

/**
 * `tools/golden/run-ingestion-golden.ts` — the decision-level companion to
 * `run-golden.ts` (plan.md §5's exit criterion, "the golden file matches").
 *
 * `run-golden.ts` proves Kafka *fidelity* - a record survives a real broker
 * round trip unchanged. It cannot say anything about Phase 2's own
 * decisions (canonical selection, classification, payload selection),
 * because every one of those runs entirely inside `processRecord` - a pure
 * function with no I/O (`ingestion.service.ts`'s own module comment). Kafka
 * mechanics (offset advance, consumer-group resume) are proven separately
 * and genuinely live, against a real broker - `plan.md` §5's "Restarting
 * the MLA..." clause. What was still missing is a mechanical check that
 * `processRecord`'s decision for every record in a named capture stays
 * exactly what it was the day the golden was recorded - the exact failure
 * class that hurt the POC twice (a record silently stops being forwarded
 * and nothing errors), applied to this phase's own logic rather than the
 * topic's.
 *
 * **No broker is started here, deliberately.** `processRecord` takes a raw
 * Kafka message value and returns a decision with nothing in between; a
 * round trip through Redpanda would prove nothing about classification that
 * feeding the capture file directly does not already prove, and would only
 * reintroduce the machine-specific `docker compose` friction
 * (`EPICS/PHASE-1-Harness/executive-summary.md`'s closing note) for zero
 * additional evidence.
 *
 * Usage:
 *   npm run golden:ingestion        -- --name raw_topic_slice_partition2 --file <path>
 *   npm run golden:ingestion:record -- --name raw_topic_slice_partition2 --file <path>
 */

interface CanonicalOutcome {
  outcome: 'forwarded' | 'skipped';
  reason?: SkipReason;
  eventType?: EventType;
  /** sha256 of the JSON-serialised selected body - full fidelity without inflating the golden file, matching `tools/golden/canonicalize.ts`'s own `valueDigest` convention. */
  bodyDigest?: string;
}

type GoldenFile = Record<string, CanonicalOutcome[]>;

interface Args {
  name: string;
  files: string[];
  record: boolean;
}

function parseArgs(argv: string[]): Args {
  const args: Args = { name: '', files: [], record: false };

  let i = 0;
  const next = (flagName: string): string => {
    i += 1;
    const value = argv[i];
    if (value === undefined) throw new Error(`${flagName} requires a value`);
    return value;
  };

  const handlers: Record<string, (flagName: string) => void> = {
    '--name': (f) => {
      args.name = next(f);
    },
    '--file': (f) => args.files.push(next(f)),
    '--record': () => {
      args.record = true;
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

  if (args.name === '') throw new Error('--name <golden-name> is required');
  if (args.files.length === 0) throw new Error('At least one --file <path> is required');
  return args;
}

const GOLDEN_DIR = join(__dirname, 'goldens');

function goldenPath(name: string): string {
  return join(GOLDEN_DIR, `ingestion_${name}.golden.json`);
}

function digest(value: string): string {
  return createHash('sha256').update(value).digest('hex');
}

/** Mirrors `processRecord`'s own input contract: a raw Kafka message value, `string | null` (`ConsumedMessage.value`) - never a pre-parsed object. */
function canonicalizeOutcome(value: string): CanonicalOutcome {
  const outcome = processRecord(value);
  if (outcome.outcome === 'forwarded') {
    return { outcome: 'forwarded', eventType: outcome.eventType, bodyDigest: digest(JSON.stringify(outcome.body)) };
  }
  return { outcome: 'skipped', reason: outcome.reason };
}

/**
 * Grouped by partition, in the capture's own timestamp/partition/offset
 * order (`load-records.ts`) - per-partition order is what a real consumer
 * sees; `processRecord` has no cross-record state, so nothing here depends
 * on that order for correctness, only for a stable, diffable golden.
 */
function buildGolden(files: string[]): GoldenFile {
  const records = loadRecords(files);
  const golden: GoldenFile = {};
  for (const record of records) {
    const partitionKey = String(record.partitionID);
    const bucket = golden[partitionKey] ?? [];
    bucket.push(canonicalizeOutcome(JSON.stringify(record.value.payload)));
    golden[partitionKey] = bucket;
  }
  return golden;
}

interface Mismatch {
  partition: string;
  index: number;
  expected?: CanonicalOutcome;
  actual?: CanonicalOutcome;
}

/** Per-partition, position-by-position - same convention as `tools/golden/diff.ts`, reimplemented rather than shared because the compared shape (a decision, not a Kafka record) is unrelated to that module's `CanonicalRecord`. */
function diffGolden(expected: GoldenFile, actual: GoldenFile): { ok: boolean; mismatches: Mismatch[] } {
  const mismatches: Mismatch[] = [];
  const partitions = new Set([...Object.keys(expected), ...Object.keys(actual)]);

  for (const partition of partitions) {
    const expectedRecords = expected[partition] ?? [];
    const actualRecords = actual[partition] ?? [];
    const length = Math.max(expectedRecords.length, actualRecords.length);
    for (let index = 0; index < length; index += 1) {
      const expectedRecord = expectedRecords[index];
      const actualRecord = actualRecords[index];
      if (JSON.stringify(expectedRecord) !== JSON.stringify(actualRecord)) {
        mismatches.push({ partition, index, expected: expectedRecord, actual: actualRecord });
      }
    }
  }

  return { ok: mismatches.length === 0, mismatches };
}

function printMismatches(mismatches: Mismatch[]): void {
  const MAX_SHOWN = 10;
  mismatches.slice(0, MAX_SHOWN).forEach((m) => {
    print(`  partition ${m.partition} index ${String(m.index)}:`);
    print(`    expected: ${m.expected !== undefined ? JSON.stringify(m.expected) : '(missing)'}`);
    print(`    actual:   ${m.actual !== undefined ? JSON.stringify(m.actual) : '(missing)'}`);
  });
  if (mismatches.length > MAX_SHOWN) print(`  ... and ${String(mismatches.length - MAX_SHOWN)} more`);
}

function main(): void {
  const args = parseArgs(process.argv.slice(2));

  print(`Loading source: ${args.files.join(', ')}`);
  const golden = buildGolden(args.files);
  const total = Object.values(golden).reduce((sum, records) => sum + records.length, 0);
  print(`Computed ${String(total)} decision(s) across ${String(Object.keys(golden).length)} partition(s).`);

  if (args.record) {
    if (!existsSync(GOLDEN_DIR)) mkdirSync(GOLDEN_DIR, { recursive: true });
    writeFileSync(goldenPath(args.name), `${JSON.stringify(golden, null, 2)}\n`);
    print(`Recorded golden: ${goldenPath(args.name)}`);
    return;
  }

  if (!existsSync(goldenPath(args.name))) {
    printError(`No golden recorded yet for "${args.name}" - run with --record first.`);
    process.exitCode = 1;
    return;
  }
  const storedGolden = JSON.parse(readFileSync(goldenPath(args.name), 'utf-8')) as GoldenFile;
  const diff = diffGolden(storedGolden, golden);
  if (!diff.ok) {
    printError(`REGRESSION - decisions differ from the checked-in golden (${String(diff.mismatches.length)} mismatch(es)):`);
    printMismatches(diff.mismatches);
    process.exitCode = 1;
    return;
  }
  print(`PASS - "${args.name}" matches its checked-in ingestion golden.`);
}

main();
