// SPDX-License-Identifier: Apache-2.0

/**
 * The Event Envelope - the entire contract between MLA and PPA. PPA never
 * reads a raw Kafka payload; this is the only shape it ever sees.
 */

/** Exactly two values - no `/TRANSFERS/NOTIFICATIONS` third route. */
export type MsgType = 'request' | 'callback';

/** The four-value classification enum - there is no fifth. */
export type EventType = 'QUOTE' | 'FXQUOTE' | 'TRANSFER' | 'FXTRANSFER';

export interface EventEnvelope {
  msgType: MsgType;
  eventType: EventType;
  /** Read straight off the event, never generated. Per-type source field: QUOTE -> quoteId, FXQUOTE -> conversionRequestId, TRANSFER -> transferId, FXTRANSFER -> commitRequestId. */
  id: string;
  /** MLA-generated UUID, fresh per event - never the Kafka message key. */
  correlationId: string;
  'fspiop-source': string;
  'fspiop-destination': string;
  /** Already base64-decoded and PII-tokenized. */
  body: Record<string, unknown>;
  /** ISO 8601, the moment MLA consumed the event from Kafka. */
  timestamp: string;
  /** Present on every envelope, populated only when a rejection shape is detected. Absent on an ordinary envelope. */
  error?: {
    code: string;
    message: string;
  };
}
