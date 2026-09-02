// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody } from '../interfaces/audit-record.interface';

/**
 * Payload selection (D6; plan.md §3.1, §5, §12 V6).
 *
 * Selects the FSPIOP-shaped body every downstream field-mapping table
 * (US-PPA-08 through 11) actually maps from - never the base64 `data:` URI
 * decode US-MLA-03's own text still asks for. **Decoding is available on
 * demand, not implemented here:** nothing in this pipeline currently needs
 * `content.dataUri`'s ISO 20022 form, and building that capability
 * speculatively is exactly what engineering-rules.md §4's "anything 'in
 * case we need it later'" rules out. If a future phase names a concrete
 * need for it, it is one small function added there, not a plumbing change
 * here.
 *
 * **Which field holds the FSPIOP form differs by family, and the topic
 * itself resolves it without needing to know the event's `eventType`:**
 * quote-family records (`postQuotes`, `putQuotesByID`, `postFxQuotes`,
 * `putFxQuotesByID`) carry the FSPIOP form in `content.transformedPayload`
 * - `content.payload` on those same records is Mojaloop's *own* ISO 20022
 * form (`CdtTrfTxInf`/`GrpHdr`), not what any field-mapping table reads
 * from. Transfer-family records (`prepareTransfer`, `commitTransfer`,
 * `prepareFxTransfer`, `reserveFxTransfer`) carry the FSPIOP form directly
 * in `content.payload` and have no `transformedPayload` at all - confirmed
 * against every canonical record in the capture pack (cross-reference.md
 * §3.3). One fallback expression is correct for every event type without a
 * branch on `eventType`, ported deliberately from the POC's `buildEnvelope`
 * (`poc-mla-ppa/mla/src/services/logic.service.ts`).
 *
 * **Diverges from the POC on one point:** the POC falls back to `{}` when
 * neither field is present. This returns `undefined` instead - a record
 * with no body at all is the "empty body" case US-MLA-03's own acceptance
 * criteria already name as a required test, and it belongs in the same
 * unreadable/permanent failure bucket as a parse failure
 * (`audit-record-parser.service.ts`, engineering-rules.md §6.1) rather than
 * silently becoming an empty envelope no one can distinguish from a real
 * one with a genuinely empty body.
 */
export const selectPayload = (record: AuditRecordBody): Record<string, unknown> | undefined =>
  record.content.transformedPayload ?? record.content.payload;
