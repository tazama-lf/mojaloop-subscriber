// SPDX-License-Identifier: Apache-2.0
import { readFileSync } from 'node:fs';
import type { CaptureRecord } from './types';

/**
 * Loads and concatenates one or more capture files. Each file is a flat JSON
 * array in Redpanda Console's export shape (verified directly against
 * `DRPP_Kafka_E2E_Pack/*.json` and `raw_export_500.json` - plan.md §1.1).
 *
 * Records are re-sorted by timestamp, then partition, then offset -
 * `DRPP_Kafka_E2E_Pack/README.md`'s own stated order, and the order
 * multi-file feeds (e.g. several corridor folders in one run) need to be
 * combined in. Per-partition offset order - the property that actually
 * matters (environment-simulation.md §3.1) - is preserved by this sort
 * exactly as it was preserved in each source file.
 */
export function loadRecords(files: string[]): CaptureRecord[] {
  const records = files.flatMap((file): CaptureRecord[] => {
    const raw = readFileSync(file, 'utf-8');
    const parsed: unknown = JSON.parse(raw);
    if (!Array.isArray(parsed)) {
      throw new Error(`${file} does not contain a JSON array of capture records`);
    }
    return parsed as CaptureRecord[];
  });

  return [...records].sort((a, b) => {
    if (a.timestamp !== b.timestamp) return a.timestamp - b.timestamp;
    if (a.partitionID !== b.partitionID) return a.partitionID - b.partitionID;
    return a.offset - b.offset;
  });
}

/**
 * `--only <id>`: a deliberately simple substring match against the raw
 * record JSON, not a modelled identifier-chain resolution. The chain rules
 * that tie e.g. `putQuotesByID` back to its `postQuotes` anchor
 * (`DRPP_Kafka_E2E_Pack/README.md` "characteristic 2") are exactly the
 * classification logic this classification-agnostic harness must not
 * reimplement (environment-simulation.md §3.2). A substring match over the
 * whole record catches every tagged and chained reference alike.
 */
export function filterByTransaction(records: CaptureRecord[], id: string): CaptureRecord[] {
  return records.filter((record) => JSON.stringify(record).includes(id));
}

/** The classification signal per D2 (plan.md §3.1) - read only to support `--drop <operation>`, never to classify. */
export function getOperation(record: CaptureRecord): string | undefined {
  const payload = record.value.payload as {
    metadata?: { trace?: { tags?: { operation?: string } } };
  };
  return payload.metadata?.trace?.tags?.operation;
}
