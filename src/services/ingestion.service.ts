// SPDX-License-Identifier: Apache-2.0
import { isCanonicalRecord, isFxQuoteRejection } from './canonical-record.service';
import { classifyEventType } from './event-classification.service';
import { selectPayload } from './payload-selection.service';
import { parseAuditRecord } from './audit-record-parser.service';
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { EventType } from '../interfaces/event-envelope.interface';

/**
 * Phase 2's per-record decision (plan.md §5's exit criterion; US-MLA-01/02/03).
 *
 * **The pipeline in one function, top to bottom, exactly as
 * engineering-rules.md §2.4 requires** - each step delegates to a named
 * helper built and tested in its own checklist step, never reimplemented
 * here:
 *
 * ```
 * parse ──▶ FX-quote-rejection check ──▶ canonical selection ──▶
 *   classification ──▶ payload selection ──▶ forwarded
 * ```
 *
 * **Ordering is load-bearing, not stylistic**, and both constraints are
 * documented at their source rather than only here:
 * - FX-quote rejection must be checked *before* canonical selection - it
 *   has no `operation` tag and would otherwise silently read as an ordinary
 *   non-canonical skip (`canonical-record.service.ts`'s module comment).
 * - Classification must run *after* canonical selection - it assumes a
 *   record has already been selected as the one to act on for its operation
 *   (`event-classification.service.ts`'s module comment).
 *
 * This function stops exactly where Phase 2 stops: at a selected payload
 * and a resolved `eventType`, ready for Phase 3's envelope construction
 * (US-MLA-04) - it builds no envelope and calls no PPA client, because
 * neither exists yet (`continue - before phase 2.md` §5).
 */

/**
 * Five, and only five, reasons a record is not forwarded - matching the
 * exit criterion's own vocabulary (`continue - before phase 2.md` §6) and
 * core-knowledge.md §9's "what is deliberately dropped" table. `'egress'`
 * is the coarse, historical name for "failed canonical selection"
 * (D1) - it covers every non-canonical half of a double-written step and
 * every operation D5 deliberately superseded (`fulfilTransfer`,
 * `fulfilFxTransfer`, `notifyFxTransfer`), not literally only the `egress`
 * action value. Splitting that further is a metrics-granularity question
 * for Phase 6, not something this phase's exit criterion asks for.
 */
export type SkipReason = 'unreadable' | 'fx-quote-rejected' | 'egress' | 'party-lookup' | 'unclassifiable';

export type IngestionOutcome =
  | {
      readonly outcome: 'forwarded';
      readonly record: AuditRecordBody;
      readonly eventType: EventType;
      readonly body: Record<string, unknown>;
    }
  | { readonly outcome: 'skipped'; readonly reason: SkipReason; readonly detail?: string };

/**
 * `value` is `ConsumedMessage.value` from `KafkaClient.run`
 * (`src/clients/kafka.client.ts`) - the raw Kafka message body, before any
 * of this phase's work has touched it.
 */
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
    // Never observed in any capture (plan.md §1.1: every canonical,
    // classified record carries a body) - a defensive path, not a modelled
    // one. Same failure kind as a parse failure (Permanent;
    // engineering-rules.md §6.1), so it shares the 'unreadable' reason
    // rather than inventing a sixth bucket for a case with no evidence
    // behind it.
    return { outcome: 'skipped', reason: 'unreadable', detail: 'canonical, classified record has no body' };
  }

  return { outcome: 'forwarded', record, eventType: classification.eventType, body };
};
