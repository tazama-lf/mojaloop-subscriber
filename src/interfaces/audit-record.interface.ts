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
    /**
     * `string | undefined` on every key, not just the ones named below -
     * Phase 3 (US-MLA-04) has to detect a genuinely missing
     * `fspiop-source`/`fspiop-destination`, and `Record<string, string>`
     * would make that check untypeable (the compiler would treat every
     * lookup as always present, exactly the lie `tags` below already
     * documents avoiding for `operation`).
     */
    headers: Record<string, string | undefined>;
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
       *
       * `httpMethod`/`httpPath` and the four per-`eventType` id tags
       * (`quoteId`, `conversionRequestId`, `transferId`, `commitRequestId`)
       * are named explicitly, all optional, for the same reason
       * (`envelope-builder.service.ts`, US-MLA-04): confirmed present with
       * zero exceptions on every *relevant* canonical record
       * (`plan.md` §3.2's tag-availability table and this story's own
       * extension of it), but genuinely absent on records that never carry
       * them (e.g. `quoteId` on a TRANSFER record) - `Record<string, string
       * | undefined>` below covers every other tag name a specific
       * operation happens to carry.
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
