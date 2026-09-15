// SPDX-License-Identifier: Apache-2.0
import type { LogContext } from './logger.interface';

/** Named methods, not a generic `raise(type, severity, message)` dispatch - each corresponds to exactly one condition, severity fixed by the method itself. */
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
  /** One DFSP public-key store lookup attempt failing - an infrastructure fault, not a security event. */
  raiseKeyStoreUnavailableAlert: (message: string, context: LogContext) => void;
  /** A parked partition's reprobe loop has not ticked in several reprobe intervals - it may have died silently. */
  raiseParkStalledAlert: (message: string, context: LogContext) => void;
}
