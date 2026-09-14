// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody, RecordAction } from '../interfaces/audit-record.interface';

/**
 * Canonical-record selection. The audit topic is not uniformly
 * double-written `start`/`egress` per logical step, so a blanket "keep
 * `start`, discard `egress`" filter drops real events - some operations
 * exist only as `egress`, and `prepareTransfer`'s `egress` half is
 * overloaded: on the happy path it's a harmless duplicate, on a rejected
 * transfer it's the leg's terminal record instead.
 *
 * **Call `isFxQuoteRejection` before `isCanonicalRecord`, not after.** An
 * FX-quote rejection has no `operation` tag, so it always reads as "not
 * canonical" to the table lookup below - correct for "do not forward", but
 * it must stay distinguishable in logs/metrics from an ordinary discarded
 * duplicate.
 */

/** The one action to act on for each `operation`. An operation with no row here is never canonical, for either of its `start`/`egress` halves. */
const CANONICAL_ACTION_BY_OPERATION: Readonly<Partial<Record<string, RecordAction>>> = {
  postQuotes: 'start',
  putQuotesByID: 'start',
  postFxQuotes: 'start',
  putFxQuotesByID: 'start',
  prepareTransfer: 'start',
  commitTransfer: 'egress',
  prepareFxTransfer: 'start',
  reserveFxTransfer: 'egress',
  // Out of scope (party discovery) - listed so it's explicitly skipped here
  // rather than silently falling through as "no row".
  putPartiesByTypeAndID: 'start',
  putPartiesErrorByTypeAndID: 'start',
};

/** A normal `prepareTransfer` body's hallmark field - the one `isTransferRejection` checks is *absent*. */
const NORMAL_TRANSFER_FIELD = 'ilpPacket';

/**
 * Detects the transfer-prepare rejection shape. The payload shape is the
 * signal - `StsRsnInf` present and the normal transfer fields absent -
 * deliberately not the `/error` URL suffix the record also carries: a URL
 * string is composed upstream and could change without notice.
 */
export const isTransferRejection = (record: AuditRecordBody): boolean => {
  const txInfAndSts = record.content.payload?.TxInfAndSts as Record<string, unknown> | undefined;
  const hasRejectionShape = txInfAndSts?.StsRsnInf !== undefined;
  const hasNormalTransferField = record.content.payload?.[NORMAL_TRANSFER_FIELD] !== undefined;
  return hasRejectionShape && !hasNormalTransferField;
};

/**
 * Detects the FX-quote rejection shape - the same rejection payload
 * `isTransferRejection` checks for, but on a record with no `operation` tag
 * at all. Never forwarded (nothing was ever submitted downstream to close
 * out); exists to fix *visibility* - this must be counted/logged distinctly,
 * never identically to an unremarkable non-canonical skip.
 */
export const isFxQuoteRejection = (record: AuditRecordBody): boolean =>
  record.metadata.trace.tags.operation === undefined && isTransferRejection(record);

/** Is this the one record to act on for its operation? `prepareTransfer`'s rejection variant is canonical regardless of the table above - a different logical event wearing the same tag. */
export const isCanonicalRecord = (record: AuditRecordBody): boolean => {
  const { operation } = record.metadata.trace.tags;
  const { action } = record.metadata.event;

  if (operation === 'prepareTransfer' && action === 'egress' && isTransferRejection(record)) return true;

  return operation !== undefined && CANONICAL_ACTION_BY_OPERATION[operation] === action;
};
