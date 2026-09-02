// SPDX-License-Identifier: Apache-2.0

/**
 * The parsed JSON body of one `topic-event-audit` Kafka record - `value.payload`
 * in the Redpanda Console export this shape is verified against (plan.md §1.1;
 * core-knowledge.md §2). This is exactly what `JSON.parse(message.value)`
 * yields from `KafkaClient.run`'s `ConsumedMessage.value`
 * (`src/clients/kafka.client.ts`) - `partition`/`offset`/`timestamp` are
 * Kafka transport metadata, delivered separately, never part of this body.
 */

/** One action ("half") of a logical step (core-knowledge.md §2.2). Not every operation is written under both - see `canonical-record.service.ts`. */
export type RecordAction = 'start' | 'egress';

export interface AuditRecordBody {
  id: string;
  type: string;
  content: {
    headers: Record<string, string>;
    /** ISO 20022 form on quote/FX-quote records, FSPIOP form on transfer records. */
    payload?: Record<string, unknown>;
    /** FSPIOP-equivalent form, present alongside `payload` on quote/FX-quote records only (D6). */
    transformedPayload?: Record<string, unknown>;
    /** Base64 ISO 20022 `data:` URI, present alongside `payload` on transfer records. Decode is available-on-demand, not mandatory (D6; plan.md §3.1). */
    dataUri?: string;
  };
  metadata: {
    event: { action: RecordAction };
    trace: {
      traceId: string;
      /**
       * Confirmed reliable classifier + identifier source (D2; core-knowledge.md
       * §2.4). Deliberately optional, unlike the POC's `AuditRecordBody`: the
       * confirmed FX-quote rejection shape carries **no** `operation` tag at
       * all (cross-reference.md F11, plan.md §5's "FX-quote rejection
       * detection" item) - typing it as always-present would be a lie the
       * type tells about a record this pipeline actually has to handle.
       */
      tags: Record<string, string> & { operation?: string };
    };
  };
}
