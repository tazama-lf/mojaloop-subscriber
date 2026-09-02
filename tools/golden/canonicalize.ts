// SPDX-License-Identifier: Apache-2.0
import { createHash } from 'node:crypto';
import type { CaptureRecord } from '../capture-feeder/types';
import { decodeHeaderValue } from '../lib/decode-header';

/**
 * One record, reduced to exactly what a faithful replay is required to
 * preserve (environment-simulation.md §3.1): the partition it lands on, its
 * key, its headers, its original timestamp, and a digest of its value.
 * Absolute offset is deliberately not part of this shape - Kafka assigns a
 * fresh one on every run, and nothing downstream may depend on it.
 */
export interface CanonicalRecord {
  partition: number;
  key: string;
  headers: Record<string, string>;
  timestampMs: number;
  /** sha256 of the JSON-serialised value - full-fidelity without inflating the golden file. */
  valueDigest: string;
}

function digest(value: string): string {
  return createHash('sha256').update(value).digest('hex');
}

export function canonicalizeSource(record: CaptureRecord): CanonicalRecord {
  const headers: Record<string, string> = {};
  for (const header of record.headers) {
    headers[header.key] = decodeHeaderValue(header.value.payload, header.value.encoding);
  }
  return {
    partition: record.partitionID,
    key: record.key.payload,
    headers,
    timestampMs: record.timestamp,
    valueDigest: digest(JSON.stringify(record.value.payload)),
  };
}

export interface ReadBackRecord {
  partition: number;
  key: string | null;
  headers: Record<string, string>;
  timestampMs: number;
  value: string;
}

export function canonicalizeReadBack(record: ReadBackRecord): CanonicalRecord {
  return {
    partition: record.partition,
    key: record.key ?? '',
    headers: record.headers,
    timestampMs: record.timestampMs,
    valueDigest: digest(record.value),
  };
}

/** Grouped by partition, in the order each group's records were seen - the property that must be preserved (per-partition order, never absolute offset or global cross-partition order). */
export function groupByPartition(records: CanonicalRecord[]): Map<number, CanonicalRecord[]> {
  const groups = new Map<number, CanonicalRecord[]>();
  for (const record of records) {
    const group = groups.get(record.partition) ?? [];
    group.push(record);
    groups.set(record.partition, group);
  }
  return groups;
}
