// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody } from '../interfaces/audit-record.interface';

/**
 * Selects the FSPIOP-shaped body every downstream field-mapping table
 * actually maps from - never a base64 `data:` URI decode. Decoding is
 * available on demand, not implemented here: nothing in this pipeline
 * currently needs `content.dataUri`'s ISO 20022 form.
 *
 * **Which field holds the FSPIOP form differs by family.** Quote-family
 * records carry it in `content.transformedPayload` - `content.payload` on
 * those same records is Mojaloop's own ISO 20022 form, not what any
 * field-mapping table reads from. Transfer-family records carry the FSPIOP
 * form directly in `content.payload` and have no `transformedPayload` at
 * all. One fallback expression is correct for every event type, no branch
 * on `eventType` needed.
 *
 * Returns `undefined`, not `{}`, when neither field is present - a record
 * with no body at all is the "empty body" case, and belongs in the same
 * unreadable/permanent-failure bucket as a parse failure rather than
 * silently becoming an empty envelope indistinguishable from a real one.
 */
export const selectPayload = (record: AuditRecordBody): Record<string, unknown> | undefined =>
  record.content.transformedPayload ?? record.content.payload;
