// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody, RecordAction } from '../interfaces/audit-record.interface';

/**
 * Canonical-record selection (D1; plan.md §3.1, §5, §12 V1).
 *
 * The audit topic is **not** uniformly double-written `start`/`egress` per
 * logical step, so a blanket "keep `start`, discard `egress`" filter drops
 * real events: `commitTransfer`, `reserveFxTransfer` and `notifyFxTransfer`
 * exist **only** as `egress`, and `prepareTransfer`'s `egress` half is
 * overloaded - on the happy path it is the harmless duplicate of its `start`
 * record, but on a rejected transfer it is instead the leg's *terminal*
 * record, carrying `TxInfAndSts.StsRsnInf` in place of the normal transfer
 * body (cross-reference.md §2 F1-F3, §3.1).
 *
 * Ported deliberately from the POC's live-verified
 * `isCanonicalRecord`/`CANONICAL_ACTION_BY_OPERATION`
 * (`poc-mla-ppa/mla/src/services/logic.service.ts`), confirmed with zero
 * exceptions across every capture available - not reimplemented from the
 * story text, which this decision (D1) has already superseded
 * (plan.md §3.1's note on story corrections being the BA's lane, not
 * engineering's).
 *
 * **Call `isFxQuoteRejection` before `isCanonicalRecord`, not after.** An
 * FX-quote rejection has no `operation` tag at all, so it always reads as
 * "not canonical" to the table lookup below - correct as far as "do not
 * forward" goes, but if a caller reaches that generic path first, this
 * record becomes indistinguishable in logs/metrics from an ordinary
 * discarded duplicate, which is exactly what plan.md §5 requires it not be.
 * The POC's own `handleMessage` checks its equivalent first for the same
 * reason (`logic.service.ts`).
 */

/**
 * The one action to act on for each `operation`, confirmed against every
 * capture (`DRPP_Kafka_E2E_Pack`, `raw_export_500.json`) with zero exceptions
 * and corroborated independently by JWS signature presence - every canonical
 * record carries one, every non-canonical counterpart does not
 * (cross-reference.md F8, F13; plan.md §14 Q2).
 *
 * `fulfilTransfer` and `fulfilFxTransfer` are deliberately absent - D5
 * settles `commitTransfer` (not `fulfilTransfer`) as the TRANSFER leg's
 * terminal trigger, and `reserveFxTransfer` (not `fulfilFxTransfer`) plays
 * the same role for FXTRANSFER; the fulfil-side operations rename themselves
 * between ingress and egress rather than repeating, so their `start` half is
 * never the one to act on. `notifyFxTransfer` is absent for the same reason
 * - `commitTransfer` already carries the FXTRANSFER commit leg's terminal
 * state. An operation with no row here is never canonical, for either of its
 * `start`/`egress` halves.
 */
const CANONICAL_ACTION_BY_OPERATION: Readonly<Partial<Record<string, RecordAction>>> = {
  postQuotes: 'start',
  putQuotesByID: 'start',
  postFxQuotes: 'start',
  putFxQuotesByID: 'start',
  prepareTransfer: 'start',
  commitTransfer: 'egress',
  prepareFxTransfer: 'start',
  reserveFxTransfer: 'egress',
  // Out of scope (party discovery, US-MLA-02) - listed so it is explicitly
  // skipped by the table lookup below rather than silently falling through
  // as "no row" and reading identically to an unclassifiable operation.
  putPartiesByTypeAndID: 'start',
  // Party-lookup rejection: overwhelmingly a `start` record in the confirmed
  // data; the rare off-pattern `egress` half is skipped as non-canonical,
  // the same as any other operation's off-pattern half.
  putPartiesErrorByTypeAndID: 'start',
};

/**
 * A normal `prepareTransfer` body's hallmark field. Its presence is what
 * `isTransferRejection` checks is *absent* - the rejection shape carries
 * only `GrpHdr`/`TxInfAndSts.StsRsnInf`, none of a normal transfer's fields
 * (`amount`, `condition`, `expiration`, `ilpPacket`, `payeeFsp`, `payerFsp`,
 * `transferId`), confirmed against `transfer-rejections.json` /
 * `classification-cases.json`. `ilpPacket` is picked as the one check
 * because it is the field every normal transfer body carries and no other
 * shape on this topic does - the ILP packet that PII tokenization (Phase 4)
 * will later have to leave untouched for the same reason (core-knowledge.md
 * §4.1).
 */
const NORMAL_TRANSFER_FIELD = 'ilpPacket';

/**
 * Detects the transfer-prepare rejection shape (cross-reference.md §2 F3,
 * §3.1). The payload shape is the primary signal - **`StsRsnInf` present
 * and the normal transfer body's own fields absent** - deliberately not the
 * `/error` URL suffix the capture also carries on the rejection's `egress`
 * record: `StsRsnInf` does not appear on any other record shape in the
 * confirmed data, while a URL string is composed by an upstream service and
 * could change without notice. This function never reads `content.url` -
 * the shape alone is sufficient, and staying independent of the URL is what
 * makes that true in code, not just in the comment (plan.md §5).
 */
export const isTransferRejection = (record: AuditRecordBody): boolean => {
  const txInfAndSts = record.content.payload?.TxInfAndSts as Record<string, unknown> | undefined;
  const hasRejectionShape = txInfAndSts?.StsRsnInf !== undefined;
  const hasNormalTransferField = record.content.payload?.[NORMAL_TRANSFER_FIELD] !== undefined;
  return hasRejectionShape && !hasNormalTransferField;
};

/**
 * Detects the FX-quote rejection shape (plan.md §5's "FX-quote rejection
 * detection" item; cross-reference.md §2 F11, §8.4). The same
 * `TxInfAndSts.StsRsnInf` shape `isTransferRejection` checks for above, but
 * on a record that carries **no `operation` tag at all** - confirmed on
 * every one of the 19 curated `fxquote-rejections.json` records, and
 * structurally identical otherwise (`GrpHdr`/`TxInfAndSts.StsRsnInf` only,
 * `isTransferRejection`'s `ilpPacket` check vacuously satisfied since no
 * quote-family body ever carries one).
 *
 * Every confirmed occurrence dies before `postQuotes` ever fires - nothing
 * was ever submitted for a `pain.001` to close out, so per
 * cross-reference.md §8.4's recommended default this is never forwarded.
 * (Whether an FX quote can fail *after* its `pain.001` is sent is still an
 * open question for COMESA - plan.md §14 Q4 - but no observed record
 * contradicts "nothing submitted yet".) What this predicate exists to fix
 * is *visibility*: the caller must count and log this distinctly, never
 * identically to the unremarkable non-canonical skip a bare table lookup
 * would otherwise produce for the same record (see the module comment
 * above on call order).
 */
export const isFxQuoteRejection = (record: AuditRecordBody): boolean =>
  record.metadata.trace.tags.operation === undefined && isTransferRejection(record);

/**
 * Step 4a-i (US-MLA-01 Method): is this the one record to act on for its
 * operation?
 *
 * `prepareTransfer`'s rejection variant is canonical regardless of what the
 * table above says for this operation's normal case - it is a different
 * logical event wearing the same `operation` tag, not the harmless `egress`
 * duplicate the table exists to discard.
 */
export const isCanonicalRecord = (record: AuditRecordBody): boolean => {
  const { operation } = record.metadata.trace.tags;
  const { action } = record.metadata.event;

  if (operation === 'prepareTransfer' && action === 'egress' && isTransferRejection(record)) return true;

  return operation !== undefined && CANONICAL_ACTION_BY_OPERATION[operation] === action;
};
