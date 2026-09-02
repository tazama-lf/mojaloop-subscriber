// SPDX-License-Identifier: Apache-2.0
import type { CanonicalRecord } from './canonicalize';

/** The checked-in golden shape: partition number (as a string key) -> its records, in order. */
export type GoldenFile = Record<string, CanonicalRecord[]>;

export function toGolden(groups: Map<number, CanonicalRecord[]>): GoldenFile {
  const golden: GoldenFile = {};
  for (const partition of [...groups.keys()].sort((a, b) => a - b)) {
    golden[String(partition)] = groups.get(partition) ?? [];
  }
  return golden;
}

export interface Mismatch {
  partition: number;
  index: number;
  expected?: CanonicalRecord;
  actual?: CanonicalRecord;
}

export interface DiffResult {
  ok: boolean;
  mismatches: Mismatch[];
}

function recordsEqual(a: CanonicalRecord, b: CanonicalRecord): boolean {
  return (
    a.partition === b.partition &&
    a.key === b.key &&
    a.timestampMs === b.timestampMs &&
    a.valueDigest === b.valueDigest &&
    JSON.stringify(a.headers) === JSON.stringify(b.headers)
  );
}

/**
 * Per-partition, position-by-position diff - never a global cross-partition
 * comparison, because absolute offset and cross-partition interleaving are
 * exactly the properties this harness does *not* reproduce
 * (environment-simulation.md §3.1). A partition present on one side only,
 * or a length mismatch, is reported the same way as a content mismatch:
 * every position past the point of disagreement, or past the shorter
 * length.
 */
export function diffGolden(expected: GoldenFile, actual: GoldenFile): DiffResult {
  const mismatches: Mismatch[] = [];
  const partitions = new Set([...Object.keys(expected), ...Object.keys(actual)].map(Number));

  for (const partition of partitions) {
    const expectedRecords = expected[String(partition)] ?? [];
    const actualRecords = actual[String(partition)] ?? [];
    const length = Math.max(expectedRecords.length, actualRecords.length);
    for (let index = 0; index < length; index += 1) {
      const expectedRecord = expectedRecords[index];
      const actualRecord = actualRecords[index];
      if (expectedRecord === undefined || actualRecord === undefined || !recordsEqual(expectedRecord, actualRecord)) {
        mismatches.push({ partition, index, expected: expectedRecord, actual: actualRecord });
      }
    }
  }

  return { ok: mismatches.length === 0, mismatches };
}
