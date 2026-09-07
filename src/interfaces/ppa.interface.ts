// SPDX-License-Identifier: Apache-2.0
import type { EventEnvelope } from './event-envelope.interface';

/**
 * The PPA delivery port (US-MLA-06/07; core-knowledge.md §3.4-3.5;
 * engineering-rules.md §2.3 names `PpaClient` directly as one of the ports
 * `services/` owns and `clients/` implements).
 *
 * `deliver` returns an already-classified outcome rather than a raw HTTP
 * status/error - the same shape every other port in this codebase takes
 * (`PiiSecretLookupResult`, `JwsVerificationResult`): interpreting a raw
 * transport failure (was this a TLS handshake failure, a 4xx, a 5xx, a
 * plain network error?) is exactly the kind of I/O-adjacent translation
 * `clients/` exists to do, so the caller never needs to know `node:https`'s
 * error shapes at all.
 *
 * **This module only defines the classification - it does not yet decide
 * what to do with each outcome.** Retry, park, and circuit-breaker
 * behaviour (US-MLA-07) consume this result; they are not built here.
 */
export type PpaDeliveryResult =
  | { readonly outcome: 'success' }
  /** 4xx - permanent, per core-knowledge.md §3.5's table: retrying a malformed envelope will not fix it. */
  | { readonly outcome: 'client-error'; readonly status: number; readonly body: string }
  /** 5xx - transient. */
  | { readonly outcome: 'server-error'; readonly status: number; readonly body: string }
  /**
   * Deliberately its own outcome, not folded into `server-error` here - R-22:
   * a handshake failure can't be told apart from a genuine misconfiguration
   * without the underlying reason, which this variant preserves. US-MLA-06's
   * own AC treats it as 5xx-equivalent (fed into the same retry/breaker
   * path) - that decision belongs to the caller consuming this result, not
   * to this port's own classification.
   */
  | { readonly outcome: 'tls-handshake-failure'; readonly reason: string }
  /** Anything else at the transport level - connection refused, DNS failure, a reset outside a TLS handshake. */
  | { readonly outcome: 'network-error'; readonly reason: string };

export interface PpaClient {
  deliver: (envelope: EventEnvelope) => Promise<PpaDeliveryResult>;
}
