// SPDX-License-Identifier: Apache-2.0
import type { CliOptions, CaptureRecord } from './types';
import { getOperation } from './load-records';
import { isResignable } from './resign';
import type { AuditRecordBody } from '../../src/interfaces/audit-record.interface';

/** A record queued for production, plus the scenario markers `produce.ts` acts on. */
export interface FeedItem {
  record: CaptureRecord;
  /** `true` -> emit malformed bytes instead of `JSON.stringify(record.value.payload)`. */
  corrupt: boolean;
  /** `true` -> drop `content.headers['fspiop-signature']` before emitting. */
  stripSignature: boolean;
  /** `true` -> re-sign against a locally generated keypair (`resign.ts`, `tools/dfsp-keys`) - US-MLA-05's own "verify against a locally re-signed fixture" instruction (`plan.md` §6). */
  resign: boolean;
  /** `true` -> mutate the body after signing, so a genuine signature check fails against it (`resign.ts`). Meaningful combined with `resign`; a no-op on verification either way if the record has no real signature to begin with. */
  tamperBody: boolean;
}

/**
 * Applies `--drop`, `--duplicate`, `--corrupt`, `--strip-signature`,
 * `--resign` and `--tamper-body` to the loaded record list. Indices are
 * positions in the list **after** `--only` filtering and **before**
 * `--drop` - i.e. the same indices the operator sees printed by `index.ts`
 * before any transformation runs, matching the
 * `DRPP_Kafka_E2E_Pack/README.md` convention of indexing the untouched array.
 */
export interface ScenarioResult {
  items: FeedItem[];
  /**
   * How many records `--resign` named that genuinely cannot be signed
   * (`isResignable`). Returned rather than silently absorbed so the caller
   * can say so out loud - a re-sign that quietly did nothing would leave an
   * operator believing a record was verifiable when it was not
   * (engineering-rules.md N10).
   */
  resignSkipped: number;
}

export function applyScenarios(records: CaptureRecord[], options: CliOptions): ScenarioResult {
  const corruptSet = new Set(options.corruptIndices);
  const stripSet = new Set(options.stripSignatureIndices);
  const resignSet = new Set(options.resignIndices);
  const tamperBodySet = new Set(options.tamperBodyIndices);
  const duplicateSet = new Set(options.duplicateIndices);
  const dropSet = new Set(options.dropOperations);

  const items: FeedItem[] = [];
  let resignSkipped = 0;
  records.forEach((record, index) => {
    if (dropSet.size > 0) {
      const operation = getOperation(record);
      if (operation !== undefined && dropSet.has(operation)) return;
    }

    // Asked once per record here, not inside `buildMessage`'s hot loop, and
    // counted against the records the operator named rather than against the
    // items finally sent - a `--duplicate`d record would otherwise be counted
    // twice for one unsignable source record.
    const resignRequested = resignSet.has(index);
    const resign = resignRequested && isResignable(record.value.payload as unknown as AuditRecordBody);
    if (resignRequested && !resign) resignSkipped += 1;

    const item: FeedItem = {
      record,
      corrupt: corruptSet.has(index),
      stripSignature: stripSet.has(index),
      resign,
      tamperBody: tamperBodySet.has(index),
    };
    items.push(item);
    // Duplicate is a copy of the (possibly corrupt/stripped) item, re-emitted
    // immediately after the original - at-least-once delivery, not a delay.
    if (duplicateSet.has(index)) items.push({ ...item });
  });

  return { items, resignSkipped };
}
