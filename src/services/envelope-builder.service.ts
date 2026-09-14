// SPDX-License-Identifier: Apache-2.0
import { isTransferRejection } from './canonical-record.service';
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { EventEnvelope, EventType, MsgType } from '../interfaces/event-envelope.interface';

/**
 * Envelope construction. Builds the MLA -> PPA contract from Phase 2's own
 * output plus two values only the orchestration layer can supply -
 * `correlationId` and `timestamp` - so this stays a pure function: no clock,
 * no UUID generator, no I/O of any kind is reached for here.
 */

/** The tag name carrying each `eventType`'s business identifier. */
const ID_TAG_BY_EVENT_TYPE: Readonly<Record<EventType, string>> = {
  QUOTE: 'quoteId',
  FXQUOTE: 'conversionRequestId',
  TRANSFER: 'transferId',
  FXTRANSFER: 'commitRequestId',
};

/** The one operation whose canonical record's id lives in httpPath, not a tag - confirmed 14/14 in raw_export_500.json (see idFromHttpPathFallback below). */
const HTTP_PATH_ID_FALLBACK_OPERATION = 'putFxQuotesByID';

/** `/fxQuotes/{conversionRequestId}` - the one confirmed shape of that operation's own httpPath tag. */
const FX_QUOTE_CALLBACK_PATH = /^\/fxQuotes\/([^/]+)$/;

/**
 * `putFxQuotesByID` is the one confirmed exception: its `conversionRequestId`
 * tag lives on the **`egress`** half, not the canonical `start` half this
 * pipeline selects. The canonical `start` record still carries the value, as
 * the trailing segment of `tags.httpPath` (`/fxQuotes/{id}`) - confirmed
 * equal to the sibling `egress` record's tag in every capture checked.
 *
 * Scoped to this one operation and this one path shape, deliberately: a
 * generic "take the last httpPath segment" fallback also matched every other
 * POST record's own resource path (`/quotes`, `/fxQuotes`, `/transfers`)
 * whenever its primary id tag happened to be absent, fabricating an `id`
 * like `"quotes"` instead of failing construction (qa-review-findings.md
 * F-02) - a value that passes schema and PPA's idempotency check would then
 * treat every subsequent quote as a duplicate of it.
 */
/** The capture group in `FX_QUOTE_CALLBACK_PATH` above. */
const CAPTURED_ID_GROUP = 1;

const idFromHttpPathFallback = (record: AuditRecordBody): string | undefined => {
  const { operation, httpPath } = record.metadata.trace.tags;
  if (operation !== HTTP_PATH_ID_FALLBACK_OPERATION || httpPath === undefined) return undefined;
  return FX_QUOTE_CALLBACK_PATH.exec(httpPath)?.[CAPTURED_ID_GROUP];
};

/** Read straight off the event, never generated. */
export const extractId = (record: AuditRecordBody, eventType: EventType): string | undefined =>
  record.metadata.trace.tags[ID_TAG_BY_EVENT_TYPE[eventType]] ?? idFromHttpPathFallback(record);

/**
 * `request` for a POST leg, `callback` for PUT/PATCH - read from
 * `tags.httpMethod`, confirmed present and unambiguous on every canonical
 * record checked. Deliberately not derived from `operation` via a lookup
 * table - `operation` already does double duty for classification and
 * canonical selection; a third table for a third purpose would be
 * derived-from-derived state.
 */
export const deriveMsgType = (record: AuditRecordBody): MsgType | undefined => {
  const method = record.metadata.trace.tags.httpMethod?.toLowerCase();
  if (method === 'post') return 'request';
  if (method === 'put' || method === 'patch') return 'callback';
  return undefined;
};

/** Populated only when `isTransferRejection` holds - the one rejection shape that ever reaches envelope construction (an FX-quote rejection is skipped upstream, before canonical selection). */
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

/** Derive, assemble, then validate completeness. Missing `msgType`, `eventType`, `id`, `fspiop-source` or `fspiop-destination` fails construction outright. */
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
