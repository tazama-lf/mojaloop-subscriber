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
 * The decision-level golden mechanism, extracted from
 * `run-ingestion-golden.ts` so that CLI's single-capture mode and its
 * `--all` registry sweep (plan.md §10's own "all five folders, the
 * partition-2 slice, and the 500-record export ... in CI") run byte-identical
 * comparison logic. Holding the comparison here rather than inline in the
 * runner is what stops CI's notion of "matches the golden" from drifting
 * from the one a developer runs locally - the one difference that would make
 * a green CI meaningless.
 *
 * Why `processRecord` and not a broker round trip: every Phase 2 decision
 * (canonical selection, classification, payload selection) runs entirely
 * inside that pure function with no I/O, so feeding the capture file
 * directly proves exactly what producing it through Redpanda would, without
 * CI needing a broker for this particular check. Kafka *fidelity* is a
 * separate claim, proven by `run-golden.ts` against a real broker.
 */

export interface CanonicalOutcome {
  outcome: 'forwarded' | 'skipped';
  reason?: SkipReason;
  eventType?: EventType;
  /** sha256 of the JSON-serialised selected body - full fidelity without inflating the golden file, matching `tools/golden/canonicalize.ts`'s own `valueDigest` convention. */
  bodyDigest?: string;
}

export type GoldenFile = Record<string, CanonicalOutcome[]>;

export interface Mismatch {
  partition: string;
  index: number;
  expected?: CanonicalOutcome;
  actual?: CanonicalOutcome;
}

const GOLDEN_DIR = join(__dirname, 'goldens');

export function goldenPath(name: string): string {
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
export function buildGolden(files: string[]): GoldenFile {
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

/** Per-partition, position-by-position - same convention as `tools/golden/diff.ts`, reimplemented rather than shared because the compared shape (a decision, not a Kafka record) is unrelated to that module's `CanonicalRecord`. */
export function diffGolden(expected: GoldenFile, actual: GoldenFile): { ok: boolean; mismatches: Mismatch[] } {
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

export function printMismatches(mismatches: Mismatch[]): void {
  const MAX_SHOWN = 10;
  mismatches.slice(0, MAX_SHOWN).forEach((m) => {
    print(`  partition ${m.partition} index ${String(m.index)}:`);
    print(`    expected: ${m.expected !== undefined ? JSON.stringify(m.expected) : '(missing)'}`);
    print(`    actual:   ${m.actual !== undefined ? JSON.stringify(m.actual) : '(missing)'}`);
  });
  if (mismatches.length > MAX_SHOWN) print(`  ... and ${String(mismatches.length - MAX_SHOWN)} more`);
}

export function countDecisions(golden: GoldenFile): number {
  return Object.values(golden).reduce((sum, records) => sum + records.length, 0);
}

export function recordGolden(name: string, golden: GoldenFile): void {
  if (!existsSync(GOLDEN_DIR)) mkdirSync(GOLDEN_DIR, { recursive: true });
  writeFileSync(goldenPath(name), `${JSON.stringify(golden, null, 2)}\n`);
}

export type VerifyResult = { status: 'pass'; decisions: number } | { status: 'missing' } | { status: 'regression'; mismatches: Mismatch[] };

/**
 * Compares a capture's freshly-computed decisions against its checked-in
 * golden. Returns the verdict rather than setting `process.exitCode`, so a
 * caller running seven captures can report all of them and then exit once -
 * a runner that bailed on the first regression would hide the other six.
 */
export function verifyGolden(name: string, files: string[]): VerifyResult {
  const golden = buildGolden(files);
  if (!existsSync(goldenPath(name))) return { status: 'missing' };
  const stored = JSON.parse(readFileSync(goldenPath(name), 'utf-8')) as GoldenFile;
  const diff = diffGolden(stored, golden);
  if (!diff.ok) return { status: 'regression', mismatches: diff.mismatches };
  return { status: 'pass', decisions: countDecisions(golden) };
}

export function reportFailure(name: string, result: VerifyResult): void {
  if (result.status === 'missing') {
    printError(`No golden recorded yet for "${name}" - run with --record first.`);
    return;
  }
  if (result.status === 'regression') {
    printError(`REGRESSION - "${name}" decisions differ from the checked-in golden (${String(result.mismatches.length)} mismatch(es)):`);
    printMismatches(result.mismatches);
  }
}
