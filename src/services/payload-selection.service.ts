// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody } from '../interfaces/audit-record.interface';

/**
 * Quote-family records carry the FSPIOP form in `transformedPayload` (`payload` is Mojaloop's own
 * ISO 20022 form there); transfer-family records carry it directly in `payload`. Returns
 * `undefined`, not `{}`, when neither is present, so an empty body isn't mistaken for a real one.
 */
export const selectPayload = (record: AuditRecordBody): Record<string, unknown> | undefined =>
  record.content.transformedPayload ?? record.content.payload;
