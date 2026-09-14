// SPDX-License-Identifier: Apache-2.0

/**
 * The parsed JSON body of one `topic-event-audit` Kafka record - `value.payload`.
 * `partition`/`offset`/`timestamp` are Kafka transport metadata, delivered
 * separately, never part of this body.
 */

/** One action ("half") of a logical step. Not every operation is written under both. */
export type RecordAction = 'start' | 'egress';

export interface AuditRecordBody {
  id: string;
  type: string;
  content: {
    /** `string | undefined` on every key - a genuinely missing header must stay detectable, not typed as always-present. */
    headers: Record<string, string | undefined>;
    /** ISO 20022 form on quote/FX-quote records, FSPIOP form on transfer records. */
    payload?: Record<string, unknown>;
    /** FSPIOP-equivalent form, present alongside `payload` on quote/FX-quote records only. */
    transformedPayload?: Record<string, unknown>;
    /** Base64 ISO 20022 `data:` URI, present alongside `payload` on transfer records. */
    dataUri?: string;
  };
  metadata: {
    event: { action: RecordAction };
    trace: {
      traceId: string;
      /**
       * Deliberately optional throughout - a confirmed FX-quote rejection
       * carries no `operation` tag at all, and the four per-`eventType` id
       * tags are genuinely absent on records that don't carry them.
       */
      tags: Record<string, string | undefined> & {
        operation?: string;
        httpMethod?: string;
        httpPath?: string;
        quoteId?: string;
        conversionRequestId?: string;
        transferId?: string;
        commitRequestId?: string;
      };
    };
  };
}
