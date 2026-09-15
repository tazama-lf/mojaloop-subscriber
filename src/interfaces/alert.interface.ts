// SPDX-License-Identifier: Apache-2.0
import type { LogContext } from './logger.interface';

/**
 * The alert port. Named methods, not a generic `raise(type, severity, message)`
 * dispatch - each corresponds to exactly one condition, severity fixed by the
 * method itself. `key-source-unavailable` is a local-dependency outage, the
 * same shape as `pii-secret-unavailable` (qa-review-findings.md F-01) - it
 * raises `raiseKeyStoreUnavailableAlert` per attempt, `raiseRetryExhaustionAlert`
 * on park, and `raiseBreakerTripAlert` on trip, exactly mirroring the PII
 * secret's own three alert paths; it is still never a security event.
 *
 * The sink is configurable - see `clients/alert.client.ts` for what "raising"
 * an alert actually does.
 */
export type AlertSeverity = 'informational' | 'failure';

export interface Alert {
  /** Missing or invalid FSPIOP-Signature. */
  raiseSecurityAlert: (message: string, context: LogContext) => void;
  /** A PPA 4xx - permanent, never retried. */
  raiseRejectionAlert: (message: string, context: LogContext) => void;
  /** A record parked after its retry burst exhausts. */
  raiseRetryExhaustionAlert: (message: string, context: LogContext) => void;
  /** A breaker's `justTripped` transition. */
  raiseBreakerTripAlert: (message: string, context: LogContext) => void;
  /** One PII tokenization attempt failing. */
  raiseTokenizationFailureAlert: (message: string, context: LogContext) => void;
  /** One DFSP public-key store lookup attempt failing (qa-review-findings.md F-01) - an infrastructure fault, not a security event; mirrors `raiseTokenizationFailureAlert`'s own per-attempt cadence. */
  raiseKeyStoreUnavailableAlert: (message: string, context: LogContext) => void;
  /** A parked partition's reprobe loop has not ticked in several reprobe intervals - it may have died silently (qa-review-findings.md F-10). */
  raiseParkStalledAlert: (message: string, context: LogContext) => void;
}
