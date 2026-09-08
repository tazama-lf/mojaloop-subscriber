// SPDX-License-Identifier: Apache-2.0
import type { EnvelopePipelineOutcome } from './envelope-pipeline.service';
import type { PpaTransientResult } from './ingestion-consumer.service';
import type { EventEnvelope } from '../interfaces/event-envelope.interface';
import type { FailureTransition } from './circuit-breaker.service';
import type { ConsumedMessage } from '../interfaces/kafka.interface';
import type { Alert } from '../interfaces/alert.interface';
import type { Logger, LogContext } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';
import type { PpaDeliveryResult } from '../interfaces/ppa.interface';

/**
 * The "how a resolved outcome is logged, metered and alerted" half of
 * `ingestion-consumer.service.ts`'s own work, split out here once Phase 6's
 * own alert wiring (`plan.md` §9's fourth checklist item) pushed that file
 * past `engineering-rules.md` §5's own "if it does not fit on a screen, it
 * is probably doing two things" heuristic (enforced mechanically here by
 * ESLint's `max-lines`). This module owns the leaf dispatch - given an
 * already-decided outcome, what line(s), which metric, and which alert - not
 * the retry/park/breaker orchestration that decides the outcome in the first
 * place; that orchestration (`resolveOutcome`, `parkAndReprobe`,
 * `parkAndReprobePpa`, `runRetryBurst`, `runPpaRetryBurst`) stays in
 * `ingestion-consumer.service.ts` and calls into this module exactly where
 * it previously called these same functions defined locally - a pure
 * relocation, not a behaviour change.
 */

/** `logger` + `metrics` + `alert` bundled - the trio nearly every function below needs, kept to one params object each so none of them breaches `@typescript-eslint/max-params` (4). Not every function that receives `LogDeps` calls `alert` - `logIngestionSkip`'s own structural skips deliberately never do (`engineering-rules.md` §9: "structural skips do not alert") - but every function that needs it already has `logger`/`metrics` in scope from the same object, so bundling it here rather than threading a fourth, separate parameter is what keeps those call sites from growing past `max-params`. */
export interface LogDeps {
  readonly logger: Logger;
  readonly metrics: Metrics;
  readonly alert: Alert;
}

type SkippedOutcome = Extract<EnvelopePipelineOutcome, { outcome: 'skipped' }>;

/**
 * Logs the breaker's escalation from an informational "this one event is
 * parked" state to a systemic "consumption is halting" one - exactly once,
 * on the transition, never repeated on every subsequent failed reprobe
 * (`engineering-rules.md` §6.2: "distinguish parked from dead" - MLA has no
 * DLQ, so the equivalent escalation here is alert severity, not a different
 * queue). `alert.raiseBreakerTripAlert` fires on the same `justTripped` gate
 * as the log line - the wired half of the escalation this comment used to
 * describe only as a log-level one (Phase 6, plan.md §9's fourth checklist
 * item). The message itself is the caller's own - shared by the PII secret's
 * process-wide breaker and PPA's per-partition one, which word the same
 * escalation differently (one names no partition since it affects all of
 * them equally; the other names the specific partition that tripped).
 */
export const logTripIfJust = (transition: FailureTransition, message: string, deps: LogDeps, context: LogContext): void => {
  if (transition.justTripped) {
    deps.logger.error(message, undefined, context);
    deps.alert.raiseBreakerTripAlert(message, context);
  }
};

/**
 * Phase 2's own five reasons (`ingestion.service.ts`) - unchanged from
 * before this story. `outcome.detail` is interpolated directly below, with
 * no `?? 'fallback'`: `EnvelopePipelineOutcome`'s `detail` field is optional
 * at the *type* level (shared across every skip reason), but `'unreadable'`
 * specifically always supplies one - both of `processRecord`'s own
 * construction sites (`ingestion.service.ts`) set `detail` unconditionally.
 * A fallback for a case that cannot occur is dead code
 * (engineering-rules.md §5) - the same finding this story's own
 * `pii-secret.client.ts` and `tokenization.service.ts` already act on.
 *
 * **No `eventType` anywhere in this function, deliberately** - every reason
 * handled here fires *before* Phase 2's own classification ever resolves
 * one (`ingestion.service.ts`'s own `processRecord`: `unreadable` fails at
 * parsing, `fx-quote-rejected`/`egress` are decided before classification
 * runs at all, and `unclassifiable`/`party-lookup` *are* classification's own
 * outcome, not a case where it succeeded). Passing a fabricated value would
 * misrepresent exactly the gap `envelope-pipeline.service.ts`'s own comment
 * on `EnvelopePipelineOutcome` names for the reasons that *do* have one.
 *
 * **Every reason increments `mla_skipped_total{reason}`**, unconditionally,
 * regardless of log level - `engineering-rules.md` §9: "a metric for every
 * decision the code makes silently," including the debug-level structural
 * skips (`egress`/`party-lookup`) that are never logged above debug.
 */
const logIngestionSkip = (outcome: SkippedOutcome, at: string, correlationId: string, deps: LogDeps): void => {
  const { logger, metrics } = deps;
  metrics.incrementSkip(outcome.reason);
  const base: LogContext = { correlationId, serviceOperation: 'ingestion.classification' };
  switch (outcome.reason) {
    case 'unreadable':
      // "log, alert" (plan.md §5) - see the module comment on why this is error-level, not a wired alert.
      logger.error(`Unreadable record at ${at}: ${outcome.detail}`, undefined, base);
      return;
    case 'fx-quote-rejected':
      // Must not read identically to the debug-level structural skips below (plan.md §5).
      logger.warn(`FX-quote rejected before the primary quote stage at ${at} - no message forwarded`, base);
      return;
    case 'unclassifiable':
      // D2's own assumption is zero exceptions in every capture available - a real hit here is worth an operator's attention.
      logger.warn(`Unclassifiable record at ${at}`, base);
      return;
    default:
      // 'egress' | 'party-lookup' - expected, not an error
      // (engineering-rules.md §6.1's "structural skip"): never logged above debug.
      logger.debug(`Skipped (${outcome.reason}) at ${at}`, base);
  }
};

/**
 * Phase 3/4's own four remaining reasons (`envelope-pipeline.service.ts`) -
 * `pii-secret-unavailable` is deliberately **not** one of the explicit cases
 * here any more. `createIngestionHandler`'s retry/park/breaker path always
 * intercepts that reason before any outcome reaches this dispatcher (a
 * success ends the retry burst before this is called at all; exhaustion
 * goes to `parkAndReprobe`, which returns without ever calling this
 * function) - it is structurally unreachable through this file's own call
 * graph, not merely rare, so keeping an explicit case for it would be dead
 * code no test can honestly exercise (engineering-rules.md §5, the same
 * finding already applied to `pii-secret.client.ts`'s and
 * `tokenization.service.ts`'s own fallback ternaries). `EnvelopeSkipReason`
 * still includes it as a *type* - `tokenizeBody`'s pure outcome contract is
 * unchanged - only this consumer-layer dispatch stopped being one of its
 * callers.
 *
 * As before, `detail` is interpolated with no `?? 'fallback'`: every
 * construction site in `envelope-pipeline.service.ts` for the four reasons
 * handled below supplies a required `string`, never `undefined`.
 *
 * **`eventType` *is* known for every reason handled here**, unlike
 * `logIngestionSkip` above - Phase 2's classification already succeeded by
 * the time any of these five fire (`envelope-pipeline.service.ts`'s own
 * comment on `EnvelopePipelineOutcome`); `outcome.eventType` is threaded
 * straight through rather than re-derived.
 *
 * **Every reason increments `mla_rejected_total{reason}`** - all five are
 * permanent, offset-advancing rejections, distinct from `logIngestionSkip`'s
 * structural skips above.
 */
const logEnvelopeSkip = (outcome: SkippedOutcome, at: string, correlationId: string, deps: LogDeps): void => {
  const { logger, metrics, alert } = deps;
  metrics.incrementRejection(outcome.reason);
  const base: LogContext = { correlationId, eventType: outcome.eventType, serviceOperation: 'ingestion.envelope' };
  const jwsContext = { ...base, serviceOperation: 'ingestion.jws' };
  switch (outcome.reason) {
    // US-MLA-05 AC: "logged as a security event, alert raised" - `SECURITY`
    // marks the log line so it is greppable/routable distinctly from an
    // ordinary error; `raiseSecurityAlert` is the wired alert itself
    // (Phase 6, plan.md §9's fourth checklist item). Same permanent-failure,
    // security-alert shape whether the header is missing or the signature
    // itself is invalid - key mismatch and tampered body are not
    // distinguished from each other in the alert, only from a key-source
    // outage (below), which is the one distinction this story requires.
    case 'missing-signature':
      logger.error(`SECURITY: missing FSPIOP-Signature at ${at}`, undefined, jwsContext);
      alert.raiseSecurityAlert(`SECURITY: missing FSPIOP-Signature at ${at}`, jwsContext);
      return;
    case 'invalid-signature':
      logger.error(`SECURITY: invalid FSPIOP-Signature at ${at}: ${outcome.detail}`, undefined, jwsContext);
      alert.raiseSecurityAlert(`SECURITY: invalid FSPIOP-Signature at ${at}: ${outcome.detail}`, jwsContext);
      return;
    case 'key-source-unavailable':
      // Deliberately NOT logged as a security event: this is an
      // infrastructure fault, not evidence of a forged or tampered event.
      // Conflating the two is exactly the failure mode US-MLA-05 names -
      // an outage silently manifesting as "every event has an invalid
      // signature."
      logger.error(`Public-key store unavailable at ${at}: ${outcome.detail}`, undefined, jwsContext);
      return;
    case 'incomplete-envelope':
      logger.error(`Incomplete envelope at ${at}: ${outcome.detail}`, undefined, base);
      return;
    default:
      // 'invalid-envelope-schema' - not expected to ever fire; see
      // envelope-pipeline.service.ts's own comment on why this check is
      // defensive, not load-bearing.
      logger.error(`Envelope failed schema validation at ${at}: ${outcome.detail}`, undefined, base);
  }
};

/**
 * US-MLA-07's own AC for a PPA 4xx: "log the full envelope as an error,
 * raise an operations alert, and advance the offset (permanent failure -
 * retrying will not fix a malformed envelope)." **The full envelope** - not
 * just its `id`/`eventType` the way every other log line in this file
 * identifies a record - is what "the full envelope" requires: an operator
 * investigating a rejected envelope needs the actual rejected body in hand,
 * not just enough to look it up elsewhere. Reached both when the very first
 * delivery attempt is a 4xx and when `runPpaRetryBurst`'s own loop exits
 * early because a retry turned permanent (its own comment) - either way,
 * this is the one place a `client-error` result is logged, and the one
 * place `mla_rejected_total{reason="client-error"}` is incremented.
 */
export const logPpaPermanentRejection = (
  delivery: Extract<PpaDeliveryResult, { outcome: 'client-error' }>,
  envelope: EventEnvelope,
  at: string,
  deps: LogDeps,
): void => {
  const { logger, metrics, alert } = deps;
  metrics.incrementRejection('client-error');
  const context: LogContext = {
    correlationId: envelope.correlationId,
    eventType: envelope.eventType,
    serviceOperation: 'ingestion.ppa-delivery',
  };
  const message = `PPA rejected the envelope at ${at} with HTTP ${String(delivery.status)} - permanent, advancing. Envelope: ${JSON.stringify(envelope)}`;
  logger.error(message, undefined, context);
  // US-MLA-07's own AC: "raise an operations alert" - the full envelope stays
  // in the log line above only; the alert payload itself carries just the
  // identifying fields `context` already has, consistent with N7's "no raw
  // PII" discipline extending to anything an external alert sink receives.
  alert.raiseRejectionAlert(`PPA rejected the envelope at ${at} with HTTP ${String(delivery.status)} - permanent, advancing`, context);
};

/**
 * Describes a still-transient PPA delivery failure's own reason, preserving
 * it rather than flattening to one generic message (engineering-rules.md
 * §6.2) - a TLS-handshake failure names the handshake specifically (R-22:
 * never folded into a generic 5xx message, even though both drive the same
 * retry/park path via `isPpaTransient`), a timeout names the configured
 * budget it breached, a 5xx names the status. Deliberately typed over
 * `PpaTransientResult`, not the full `PpaDeliveryResult` union - `success`
 * and `client-error` each have their own, differently-shaped log line
 * elsewhere in this codebase, so a case for either here would be dead code
 * no test could honestly reach (engineering-rules.md §5).
 */
export const describePpaFailure = (delivery: PpaTransientResult): string => {
  switch (delivery.outcome) {
    case 'server-error':
      return `PPA returned HTTP ${String(delivery.status)}`;
    case 'timeout':
      return `PPA did not respond within ${String(delivery.timeoutMs)}ms`;
    case 'tls-handshake-failure':
      return `PPA TLS handshake failed: ${delivery.reason}`;
    case 'network-error':
      return `PPA unreachable: ${delivery.reason}`;
  }
};

const PHASE_2_SKIP_REASONS: ReadonlySet<string> = new Set(['unreadable', 'fx-quote-rejected', 'unclassifiable', 'egress', 'party-lookup']);

/** Logs an already-resolved outcome and records its metric. Split out from the old `logOutcome` so `createIngestionHandler`/`resolveOutcome` can interleave the retry/park logic between computing an outcome and logging it. */
export const logResolvedOutcome = (
  outcome: EnvelopePipelineOutcome,
  message: ConsumedMessage,
  correlationId: string,
  deps: LogDeps,
): void => {
  const { logger, metrics } = deps;
  const at = `partition ${String(message.partition)} offset ${message.offset}`;

  if (outcome.outcome === 'forwarded') {
    metrics.incrementForwarded(outcome.envelope.eventType);
    logger.log(`Forwarded ${outcome.envelope.eventType} (id=${outcome.envelope.id}) at ${at}`, {
      correlationId: outcome.envelope.correlationId,
      eventType: outcome.envelope.eventType,
      serviceOperation: 'ingestion.ppa-delivery',
    });
    return;
  }

  if (PHASE_2_SKIP_REASONS.has(outcome.reason)) {
    logIngestionSkip(outcome, at, correlationId, deps);
    return;
  }
  logEnvelopeSkip(outcome, at, correlationId, deps);
};
