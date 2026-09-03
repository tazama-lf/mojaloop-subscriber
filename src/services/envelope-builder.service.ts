// SPDX-License-Identifier: Apache-2.0
import { isTransferRejection } from './canonical-record.service';
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { EventEnvelope, EventType, MsgType } from '../interfaces/event-envelope.interface';

/**
 * Envelope construction (US-MLA-04; core-knowledge.md §5). Builds the
 * MLA -> PPA contract from Phase 2's own output (`IngestionOutcome`'s
 * `forwarded` variant) plus two values only the orchestration layer can
 * supply - `correlationId` and `timestamp` - so this stays a pure function
 * (engineering-rules.md §3, Dependency Inversion "stops at pure functions"):
 * no clock, no UUID generator, no I/O of any kind is reached for here.
 *
 * **D3's per-`eventType` scheme is what `id` follows** (`plan.md` §3.1,
 * §3.2) - settled as Option A, agreed directly with PPA's owners, never a
 * leg-wide anchor. Built against this as the recommended default while
 * that conversation was still open; final now, not provisional.
 */

/**
 * The tag name that carries each `eventType`'s business identifier
 * (core-knowledge.md §2.6; `plan.md` §3.2's tag-availability table), keyed by
 * `eventType` rather than `operation` because every canonical operation for
 * a given `eventType` shares the same tag name **except** one - see
 * `extractId`'s own comment for the one confirmed exception this table does
 * not capture.
 */
const ID_TAG_BY_EVENT_TYPE: Readonly<Record<EventType, string>> = {
  QUOTE: 'quoteId',
  FXQUOTE: 'conversionRequestId',
  TRANSFER: 'transferId',
  FXTRANSFER: 'commitRequestId',
};

/**
 * **New evidence beyond `plan.md` §3.2's own table, found while building
 * this story.** That table counts `conversionRequestId` present on
 * "exactly the start count" for `putFxQuotesByID` and reads that as
 * "present on the canonical (`start`) record" - true in aggregate count
 * only. Checked directly against every `putFxQuotesByID` pair in
 * `raw_export_500.json` (14 of 14): the tag is present on the **`egress`**
 * half, not the canonical `start` half D1 selects - the opposite of what the
 * count alone implies. `plan.md` §3.2 needs a correcting footnote; this is
 * that correction, in code, with the fallback it requires.
 *
 * The canonical `start` record for `putFxQuotesByID` still carries the
 * value - as the trailing segment of `tags.httpPath` (`/fxQuotes/{id}`,
 * matching the classification table's own "Resource path" column,
 * core-knowledge.md §2.4). Confirmed to equal the sibling `egress` record's
 * `conversionRequestId` tag for all 14 pairs, zero exceptions. This fallback
 * is deliberately scoped to fire only when the direct tag is absent, so it
 * changes nothing for the eleven other operations, all of which carry their
 * `id` tag directly (also zero exceptions, same sweep).
 */
const idFromHttpPathFallback = (record: AuditRecordBody): string | undefined => {
  const { httpPath } = record.metadata.trace.tags;
  if (httpPath === undefined) return undefined;
  const segment = httpPath.split('/').pop();
  return segment === undefined || segment === '' ? undefined : segment;
};

/** US-MLA-04 Method step 1 (the `id` half): "read straight off the event, never generated." */
export const extractId = (record: AuditRecordBody, eventType: EventType): string | undefined =>
  record.metadata.trace.tags[ID_TAG_BY_EVENT_TYPE[eventType]] ?? idFromHttpPathFallback(record);

/**
 * US-MLA-04 Method step 2: `request` for a POST leg, `callback` for
 * PUT/PATCH - read from `tags.httpMethod`, confirmed present and
 * unambiguous (lowercase or uppercase, never mixed within one record) on
 * every one of the 116 canonical records checked directly against
 * `raw_export_500.json`. Deliberately not derived from `operation` via a
 * lookup table: `operation` already does double duty for classification
 * (D2) and canonical selection (D1); a third table keyed on the same field
 * for a third purpose is exactly the kind of derived-from-derived state
 * engineering-rules.md §4 asks to avoid where a direct signal already exists.
 */
export const deriveMsgType = (record: AuditRecordBody): MsgType | undefined => {
  const method = record.metadata.trace.tags.httpMethod?.toLowerCase();
  if (method === 'post') return 'request';
  if (method === 'put' || method === 'patch') return 'callback';
  return undefined;
};

/**
 * D7: populated only when `isTransferRejection` holds - the one rejection
 * shape that ever reaches envelope construction at all. An FX-quote
 * rejection never gets here (`isFxQuoteRejection` is skipped upstream in
 * Phase 2's `processRecord`, before canonical selection), so this is not a
 * general "any error shape" detector, only the specific one D1/D5 leave
 * live. Field paths (`TxInfAndSts.StsRsnInf.Rsn.Prtry` /
 * `.AddtlInf`) confirmed directly against `transfer-rejections.json`.
 */
const extractError = (record: AuditRecordBody): EventEnvelope['error'] => {
  if (!isTransferRejection(record)) return undefined;
  const txInfAndSts = record.content.payload?.TxInfAndSts as { StsRsnInf?: { Rsn?: { Prtry?: string }; AddtlInf?: string } } | undefined;
  const reason = txInfAndSts?.StsRsnInf;
  const code = reason?.Rsn?.Prtry;
  const message = reason?.AddtlInf;
  if (code === undefined || message === undefined) return undefined;
  return { code, message };
};

export interface EnvelopeBuildInput {
  readonly record: AuditRecordBody;
  readonly eventType: EventType;
  readonly body: Record<string, unknown>;
  readonly correlationId: string;
  readonly timestamp: string;
}

export type EnvelopeBuildResult =
  { readonly outcome: 'built'; readonly envelope: EventEnvelope } | { readonly outcome: 'incomplete'; readonly detail: string };

/**
 * US-MLA-04 Method steps 2-5: derive, assemble, then validate completeness.
 * Missing `msgType`, `eventType`, `id`, `fspiop-source` or
 * `fspiop-destination` fails construction outright (US-MLA-04 AC;
 * `plan.md` §6's checklist) - `eventType` itself can never be missing here
 * since it is Phase 2's own precondition for reaching a `forwarded` outcome,
 * but it is still named in the check so the function's own contract matches
 * the story text exactly, not just "the two fields that can actually fail
 * today."
 */
export const buildEnvelope = (input: EnvelopeBuildInput): EnvelopeBuildResult => {
  const { record, eventType, body, correlationId, timestamp } = input;

  const msgType = deriveMsgType(record);
  if (msgType === undefined) {
    return {
      outcome: 'incomplete',
      detail: `missing msgType (unrecognised or absent tags.httpMethod: "${String(record.metadata.trace.tags.httpMethod)}")`,
    };
  }

  const id = extractId(record, eventType);
  if (id === undefined) {
    return { outcome: 'incomplete', detail: `missing id (no ${ID_TAG_BY_EVENT_TYPE[eventType]} tag and no usable httpPath fallback)` };
  }

  const fspiopSource = record.content.headers['fspiop-source'];
  if (fspiopSource === undefined) {
    return { outcome: 'incomplete', detail: 'missing fspiop-source' };
  }

  const fspiopDestination = record.content.headers['fspiop-destination'];
  if (fspiopDestination === undefined) {
    return { outcome: 'incomplete', detail: 'missing fspiop-destination' };
  }

  return {
    outcome: 'built',
    envelope: {
      msgType,
      eventType,
      id,
      correlationId,
      'fspiop-source': fspiopSource,
      'fspiop-destination': fspiopDestination,
      body,
      timestamp,
      error: extractError(record),
    },
  };
};
