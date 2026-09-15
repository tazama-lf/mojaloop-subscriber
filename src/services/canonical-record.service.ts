// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody, RecordAction } from '../interfaces/audit-record.interface';

/**
 * Not a blanket "keep `start`, discard `egress`" filter - some operations exist only as `egress`,
 * and `prepareTransfer`'s `egress` half is a harmless duplicate on the happy path but the leg's
 * terminal record on a rejection.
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

/** Payload shape is the signal (`StsRsnInf` present, normal transfer fields absent), not the `/error` URL suffix - a URL string could change without notice. */
export const isTransferRejection = (record: AuditRecordBody): boolean => {
  const txInfAndSts = record.content.payload?.TxInfAndSts as Record<string, unknown> | undefined;
  const hasRejectionShape = txInfAndSts?.StsRsnInf !== undefined;
  const hasNormalTransferField = record.content.payload?.[NORMAL_TRANSFER_FIELD] !== undefined;
  return hasRejectionShape && !hasNormalTransferField;
};

/** Same rejection payload as `isTransferRejection`, but with no `operation` tag - exists so it's counted/logged distinctly, not as an unremarkable non-canonical skip. */
export const isFxQuoteRejection = (record: AuditRecordBody): boolean =>
  record.metadata.trace.tags.operation === undefined && isTransferRejection(record);

/** Is this the one record to act on for its operation? `prepareTransfer`'s rejection variant is canonical regardless of the table above - a different logical event wearing the same tag. */
export const isCanonicalRecord = (record: AuditRecordBody): boolean => {
  const { operation } = record.metadata.trace.tags;
  const { action } = record.metadata.event;

  if (operation === 'prepareTransfer' && action === 'egress' && isTransferRejection(record)) return true;

  return operation !== undefined && CANONICAL_ACTION_BY_OPERATION[operation] === action;
};
