// SPDX-License-Identifier: Apache-2.0
import { isCanonicalRecord, isFxQuoteRejection } from './canonical-record.service';
import { classifyEventType } from './event-classification.service';
import { selectPayload } from './payload-selection.service';
import { parseAuditRecord } from './audit-record-parser.service';
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { EventType } from '../interfaces/event-envelope.interface';

/**
 * Ordering is load-bearing: FX-quote rejection must be checked before canonical selection (it has
 * no `operation` tag and would otherwise read as an ordinary non-canonical skip), and
 * classification must run after (it assumes a record has already been selected).
 */

/** Five, and only five, reasons a record is not forwarded. `'egress'` is the coarse name for "failed canonical selection" - it covers every non-canonical half of a double-written step, not literally only the `egress` action value. */
export type SkipReason = 'unreadable' | 'fx-quote-rejected' | 'egress' | 'party-lookup' | 'unclassifiable';

export type IngestionOutcome =
  | {
      readonly outcome: 'forwarded';
      readonly record: AuditRecordBody;
      readonly eventType: EventType;
      readonly body: Record<string, unknown>;
    }
  | { readonly outcome: 'skipped'; readonly reason: SkipReason; readonly detail?: string };

/** `value` is `ConsumedMessage.value` from `KafkaClient.run` - the raw Kafka message body, before any of this phase's work has touched it. */
export const processRecord = (value: string | null): IngestionOutcome => {
  const parsed = parseAuditRecord(value);
  if (parsed.outcome === 'unreadable') {
    return { outcome: 'skipped', reason: 'unreadable', detail: parsed.reason };
  }
  const { record } = parsed;

  if (isFxQuoteRejection(record)) {
    return { outcome: 'skipped', reason: 'fx-quote-rejected' };
  }

  if (!isCanonicalRecord(record)) {
    return { outcome: 'skipped', reason: 'egress' };
  }

  const classification = classifyEventType(record);
  if (classification.outcome !== 'classified') {
    return { outcome: 'skipped', reason: classification.outcome };
  }

  const body = selectPayload(record);
  if (body === undefined) {
    // Never observed in any capture - a defensive path, not a modelled one.
    // Shares the 'unreadable' reason rather than inventing a sixth bucket
    // for a case with no evidence behind it.
    return { outcome: 'skipped', reason: 'unreadable', detail: 'canonical, classified record has no body' };
  }

  return { outcome: 'forwarded', record, eventType: classification.eventType, body };
};
