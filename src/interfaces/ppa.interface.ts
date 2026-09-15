// SPDX-License-Identifier: Apache-2.0
import type { EventEnvelope } from './event-envelope.interface';

/** `deliver` returns an already-classified outcome rather than a raw HTTP status/error - the caller never needs to know `node:https`'s error shapes. */
export type PpaDeliveryResult =
  | { readonly outcome: 'success' }
  /** 4xx - permanent, retrying a malformed envelope will not fix it. */
  | { readonly outcome: 'client-error'; readonly status: number; readonly body: string }
  /** 5xx - transient. */
  | { readonly outcome: 'server-error'; readonly status: number; readonly body: string }
  /** Its own outcome, not folded into `server-error` - preserves the underlying reason a handshake failure carries. Treated as 5xx-equivalent by the caller. */
  | { readonly outcome: 'tls-handshake-failure'; readonly reason: string }
  /** Anything else at the transport level - connection refused, DNS failure, a reset outside a TLS handshake. */
  | { readonly outcome: 'network-error'; readonly reason: string }
  /** The per-call timeout was breached before a response arrived. Its own outcome so it stays diagnosable as itself, even though it's fed into the same retry/breaker path as an ordinary 5xx. */
  | { readonly outcome: 'timeout'; readonly timeoutMs: number };

export interface PpaClient {
  deliver: (envelope: EventEnvelope) => Promise<PpaDeliveryResult>;
  /** Cheap `GET /health/ready` check used once a partition's breaker has tripped, instead of a full envelope POST. */
  probeReady: () => Promise<boolean>;
}
