// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody, RecordAction } from '../interfaces/audit-record.interface';

/**
 * Reads a raw Kafka message value into a typed `AuditRecordBody`, or reports
 * why it could not be (plan.md §5's "Unreadable-record path" item;
 * US-MLA-01/03's "malformed message"/"malformed base64"/"empty body"
 * acceptance criteria - generalised under D6, since there is no mandatory
 * decode step left to fail; see `payload-selection.service.ts`'s own note
 * on the "empty body" case).
 *
 * This is the boundary parse (engineering-rules.md §5: "parse at the
 * boundary, trust inward") - every field checked here is one a later
 * pipeline stage (`canonical-record.service.ts`,
 * `event-classification.service.ts`) already dereferences unguarded, on the
 * assumption that a record reaching them has already passed through here.
 * Fields nothing downstream yet reads (`content.headers`, `id`, `type`) are
 * deliberately not validated - Phase 3's envelope construction is where
 * `fspiop-source`/`-destination` first become load-bearing (US-MLA-04), and
 * that is where their own validation belongs, not a speculative check here
 * for a field this phase never touches.
 *
 * Ported deliberately from the POC's `parseAuditMessage`
 * (`poc-mla-ppa/mla/src/services/logic.service.ts`), extended with a
 * structural shape check the POC only ran at the top level (`metadata`/
 * `content` presence) - a record missing `metadata.trace.tags`, for
 * example, is valid JSON that would otherwise crash three layers downstream
 * with a raw `TypeError` reading `.operation` off `undefined`, not surface
 * as a clean "unreadable" outcome at the point it should be caught.
 */

const VALID_ACTIONS: ReadonlySet<string> = new Set<RecordAction>(['start', 'egress']);

const isRecord = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null;

/**
 * Only the paths `isCanonicalRecord` / `classifyEventType` / `selectPayload`
 * already dereference unguarded: `metadata.event.action`,
 * `metadata.trace.tags`, and that `content` itself is an object. See the
 * module comment above for why nothing else is checked here.
 */
const hasAuditRecordShape = (value: unknown): value is AuditRecordBody => {
  if (!isRecord(value)) return false;

  const { content, metadata } = value;
  if (!isRecord(content)) return false;
  if (!isRecord(metadata)) return false;

  const { event, trace } = metadata;
  if (!isRecord(event) || typeof event.action !== 'string' || !VALID_ACTIONS.has(event.action)) return false;
  if (!isRecord(trace) || !isRecord(trace.tags)) return false;

  return true;
};

/**
 * Never a bare `AuditRecordBody | undefined` - the caller has to be able to
 * log and alert on *why* a record was unreadable (plan.md §5), not just
 * that it was.
 */
export type ParseResult =
  { readonly outcome: 'parsed'; readonly record: AuditRecordBody } | { readonly outcome: 'unreadable'; readonly reason: string };

/**
 * US-MLA-01 Method steps 1-2: decode the raw Kafka message value. A
 * transport parse only - `content.payload`/`content.transformedPayload` are
 * already plain JSON once this succeeds; there is no base64 step here (D6;
 * `payload-selection.service.ts`).
 *
 * `value` is `ConsumedMessage.value` from `KafkaClient.run`
 * (`src/clients/kafka.client.ts`) - already `string | null`, never a
 * `Buffer`; the client did that decode.
 */
export const parseAuditRecord = (value: string | null): ParseResult => {
  if (value === null) {
    return { outcome: 'unreadable', reason: 'empty Kafka message value' };
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch (err) {
    return { outcome: 'unreadable', reason: `malformed JSON: ${err instanceof Error ? err.message : String(err)}` };
  }

  if (!hasAuditRecordShape(parsed)) {
    return { outcome: 'unreadable', reason: 'not a topic-event-audit record - missing or malformed metadata/content' };
  }

  return { outcome: 'parsed', record: parsed };
};
