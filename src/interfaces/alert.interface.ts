// SPDX-License-Identifier: Apache-2.0
import type { LogContext } from './logger.interface';

/**
 * The alert port. Named methods, not a generic `raise(type, severity, message)`
 * dispatch - each corresponds to exactly one condition, severity fixed by the
 * method itself. `key-source-unavailable` deliberately raises none of these -
 * an infrastructure outage, not a security event.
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
}
