// SPDX-License-Identifier: Apache-2.0
import type { LogContext } from './logger.interface';

/**
 * The alert port (Phase 6, `plan.md` §9's fourth and final checklist item;
 * `engineering-rules.md` §9's own two rules this exists to make literally
 * true rather than aspirational: "a log line is not an alert and an alert
 * is not a log line," and "alerts are actionable"). Named methods, not a
 * generic `raise(type, severity, message)` dispatch - the same shape
 * `Logger` and `Metrics` already establish in this codebase
 * (`metrics.interface.ts`'s own comment on why): each method corresponds to
 * exactly one of the five conditions `plan.md` §9 names, with its severity
 * fixed by the method itself rather than left to a caller to get right.
 *
 * **Wired at exactly the five points `ingestion-consumer.service.ts` used to
 * mark "not claimed as a wired alert"**: missing/invalid signature
 * (`raiseSecurityAlert`), a PPA 4xx (`raiseRejectionAlert`), a record parked
 * once its retry burst exhausts - PII secret or PPA delivery
 * (`raiseRetryExhaustionAlert`), a breaker's `justTripped` transition - PII,
 * process-wide, or PPA, per-partition (`raiseBreakerTripAlert`), and a PII
 * tokenization attempt failing (`raiseTokenizationFailureAlert`).
 * `key-source-unavailable` deliberately raises none of these - an
 * infrastructure outage, not a security event or one of the five named
 * conditions (`ingestion-consumer.service.ts`'s own comment on that reason).
 *
 * **Severity follows `engineering-rules.md` §6.2's own "parked" vs "dead"
 * distinction**, generalised to MLA's own two escalation tiers even though
 * MLA has no DLQ (`core-knowledge.md` §9's own table: MLA's analogue is
 * parked-entry count and retry-exhaustion count, not a DLQ depth):
 * `informational` for a park (live recovery in progress) and a tokenization
 * attempt failing (a degrading signal, not yet systemic -
 * `engineering-rules.md` §9's "are we degrading?" bucket, mirroring
 * `Metrics.incrementTokenizationFailure`'s own per-attempt cadence);
 * `failure` for a breaker trip (the systemic escalation), a permanent PPA
 * rejection, and a security event.
 *
 * **The sink is configurable, per `plan.md` §9's own Blocked note** - R-37
 * (alerting destination/routing) is still open with CCH. See
 * `clients/alert.client.ts` for what "raising" an alert actually does with
 * each call.
 */
export type AlertSeverity = 'informational' | 'failure';

export interface Alert {
  /** US-MLA-05's own AC: "logged as a security event, alert raised" - missing or invalid FSPIOP-Signature. */
  raiseSecurityAlert: (message: string, context: LogContext) => void;
  /** US-MLA-07's own AC: "raise an operations alert" on a PPA 4xx - permanent, never retried. */
  raiseRejectionAlert: (message: string, context: LogContext) => void;
  /** A record parked after its retry burst exhausts (PII secret or PPA delivery) - informational: live recovery state, not yet a systemic failure. */
  raiseRetryExhaustionAlert: (message: string, context: LogContext) => void;
  /** A breaker's `justTripped` transition (PII, process-wide, or PPA, per-partition) - the escalation from one parked event to consumption halting on the affected partition(s). */
  raiseBreakerTripAlert: (message: string, context: LogContext) => void;
  /** One PII tokenization attempt failing - fires on every attempt, mirroring `Metrics.incrementTokenizationFailure`'s own cadence, deliberately: the rate is what an operator alerts on, not any single occurrence, which is exactly why the default sink is a counter, not a page. */
  raiseTokenizationFailureAlert: (message: string, context: LogContext) => void;
}
