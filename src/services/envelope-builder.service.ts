// SPDX-License-Identifier: Apache-2.0
import { isTransferRejection } from './canonical-record.service';
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { EventEnvelope, EventType, MsgType } from '../interfaces/event-envelope.interface';

/** Pure function: `correlationId`/`timestamp` are supplied by the caller, never a clock or UUID generator reached for here. */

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
 * Scoped to this one operation and path shape deliberately: a generic "take the last httpPath
 * segment" fallback also matched other POST records' own resource paths, fabricating an id like
 * `"quotes"` that would pass schema and make PPA treat every subsequent quote as a duplicate.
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

/** Not derived from `operation` via a lookup table - `operation` already does double duty for classification and canonical selection. */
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
