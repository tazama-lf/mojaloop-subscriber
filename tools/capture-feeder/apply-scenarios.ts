// SPDX-License-Identifier: Apache-2.0
import type { CliOptions, CaptureRecord } from './types';
import { getOperation } from './load-records';

/** A record queued for production, plus the scenario markers `produce.ts` acts on. */
export interface FeedItem {
  record: CaptureRecord;
  /** `true` -> emit malformed bytes instead of `JSON.stringify(record.value.payload)`. */
  corrupt: boolean;
  /** `true` -> drop `content.headers['fspiop-signature']` before emitting. */
  stripSignature: boolean;
}

/**
 * Applies `--drop`, `--duplicate`, `--corrupt` and `--strip-signature` to the
 * loaded record list. Indices are positions in the list **after** `--only`
 * filtering and **before** `--drop` - i.e. the same indices the operator sees
 * printed by `index.ts` before any transformation runs, matching the
 * `DRPP_Kafka_E2E_Pack/README.md` convention of indexing the untouched array.
 */
export function applyScenarios(records: CaptureRecord[], options: CliOptions): FeedItem[] {
  const corruptSet = new Set(options.corruptIndices);
  const stripSet = new Set(options.stripSignatureIndices);
  const duplicateSet = new Set(options.duplicateIndices);
  const dropSet = new Set(options.dropOperations);

  const items: FeedItem[] = [];
  records.forEach((record, index) => {
    if (dropSet.size > 0) {
      const operation = getOperation(record);
      if (operation !== undefined && dropSet.has(operation)) return;
    }

    const item: FeedItem = {
      record,
      corrupt: corruptSet.has(index),
      stripSignature: stripSet.has(index),
    };
    items.push(item);
    // Duplicate is a copy of the (possibly corrupt/stripped) item, re-emitted
    // immediately after the original - at-least-once delivery, not a delay.
    if (duplicateSet.has(index)) items.push({ ...item });
  });

  return items;
}
