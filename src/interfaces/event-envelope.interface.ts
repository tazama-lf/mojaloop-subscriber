// SPDX-License-Identifier: Apache-2.0

/**
 * The Event Envelope — the entire contract between MLA and PPA
 * (core-knowledge.md §5; US-MLA-04). PPA never reads a raw Kafka payload; this
 * is the only shape it ever sees.
 *
 * Field set is settled and does not depend on D3 (`continue - before
 * harness.md` §3): D3 only changes what `id` *means* — a per-`eventType`
 * business identifier versus a leg-wide anchor — not whether the field
 * exists or what type it has. `msgType` cardinality (D4) and the `error`
 * field (D7) are both settled (plan.md §3.1) and are reflected here.
 */

/** Exactly two values (D4) — no `/TRANSFERS/NOTIFICATIONS` third route. */
export type MsgType = 'request' | 'callback';

/** The four-value classification enum (US-MLA-02) — there is no fifth. */
export type EventType = 'QUOTE' | 'FXQUOTE' | 'TRANSFER' | 'FXTRANSFER';

export interface EventEnvelope {
  msgType: MsgType;
  eventType: EventType;
  /**
   * Read straight off the event, never generated. Per-type source field
   * (US-MLA-04): QUOTE -> quoteId, FXQUOTE -> conversionRequestId,
   * TRANSFER -> transferId, FXTRANSFER -> commitRequestId.
   */
  id: string;
  /** MLA-generated UUID, fresh per event — never the Kafka message key. */
  correlationId: string;
  'fspiop-source': string;
  'fspiop-destination': string;
  /** Already base64-decoded (D6) and, from Phase 4 onward, PII-tokenized. */
  body: Record<string, unknown>;
  /** ISO 8601, the moment MLA consumed the event from Kafka. */
  timestamp: string;
  /**
   * D7 — present on every envelope, populated only when a rejection shape
   * is detected (a `prepareTransfer` shape-check hit, or the FX-quote
   * rejection shape). `undefined`/absent on an ordinary envelope.
   */
  error?: {
    code: string;
    message: string;
  };
}
