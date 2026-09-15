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

/** Leaf dispatch only - given an already-decided outcome, logs/meters/alerts it; retry/park/breaker orchestration stays in `ingestion-consumer.service.ts`. */

/** `logger` + `metrics` + `alert` bundled, the trio nearly every function below needs. Not every function calls `alert` - structural skips deliberately never do. */
export interface LogDeps {
  readonly logger: Logger;
  readonly metrics: Metrics;
  readonly alert: Alert;
}

type SkippedOutcome = Extract<EnvelopePipelineOutcome, { outcome: 'skipped' }>;

/** Logs the breaker's escalation from an informational "one event parked" state to a systemic "consumption is halting" one - exactly once, on the transition, never repeated on every subsequent failed reprobe. */
export const logTripIfJust = (transition: FailureTransition, message: string, deps: LogDeps, context: LogContext): void => {
  if (transition.justTripped) {
    deps.logger.error(message, undefined, context);
    deps.alert.raiseBreakerTripAlert(message, context);
  }
};

/** No `eventType` here, deliberately - every reason handled fires before classification ever resolves one. */
const logIngestionSkip = (outcome: SkippedOutcome, at: string, correlationId: string, deps: LogDeps): void => {
  const { logger, metrics } = deps;
  metrics.incrementSkip(outcome.reason);
  const base: LogContext = { correlationId, serviceOperation: 'ingestion.classification' };
  switch (outcome.reason) {
    case 'unreadable':
      logger.error(`Unreadable record at ${at}: ${outcome.detail}`, undefined, base);
      return;
    case 'fx-quote-rejected':
      // Must not read identically to the debug-level structural skips below.
      logger.warn(`FX-quote rejected before the primary quote stage at ${at} - no message forwarded`, base);
      return;
    case 'unclassifiable':
      logger.warn(`Unclassifiable record at ${at}`, base);
      return;
    default:
      // 'egress' | 'party-lookup' - expected, not an error; never logged above debug.
      logger.debug(`Skipped (${outcome.reason}) at ${at}`, base);
  }
};

/**
 * `pii-secret-unavailable`/`key-source-unavailable` have no case here - `createIngestionHandler`'s
 * retry/park/breaker path always intercepts both before an outcome reaches this dispatcher.
 */
const logEnvelopeSkip = (outcome: SkippedOutcome, at: string, correlationId: string, deps: LogDeps): void => {
  const { logger, metrics, alert } = deps;
  metrics.incrementRejection(outcome.reason);
  const base: LogContext = { correlationId, eventType: outcome.eventType, serviceOperation: 'ingestion.envelope' };
  const jwsContext = { ...base, serviceOperation: 'ingestion.jws' };
  switch (outcome.reason) {
    // `SECURITY` prefix marks the log line so it's greppable/routable distinctly from an ordinary error.
    case 'missing-signature':
      logger.error(`SECURITY: missing FSPIOP-Signature at ${at}`, undefined, jwsContext);
      alert.raiseSecurityAlert(`SECURITY: missing FSPIOP-Signature at ${at}`, jwsContext);
      return;
    case 'invalid-signature':
      logger.error(`SECURITY: invalid FSPIOP-Signature at ${at}: ${outcome.detail}`, undefined, jwsContext);
      alert.raiseSecurityAlert(`SECURITY: invalid FSPIOP-Signature at ${at}: ${outcome.detail}`, jwsContext);
      return;
    case 'incomplete-envelope':
      logger.error(`Incomplete envelope at ${at}: ${outcome.detail}`, undefined, base);
      return;
    default:
      // 'invalid-envelope-schema' - not expected to fire; see envelope-pipeline.service.ts for why this check is defensive, not load-bearing.
      logger.error(`Envelope failed schema validation at ${at}: ${outcome.detail}`, undefined, base);
  }
};

/** Logs the full envelope, not just `id`/`eventType` - an operator investigating a rejection needs the actual rejected body in hand. */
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
  // The full envelope stays in the log line above only - the alert payload carries just the identifying fields, never raw PII.
  alert.raiseRejectionAlert(`PPA rejected the envelope at ${at} with HTTP ${String(delivery.status)} - permanent, advancing`, context);
};

/** Describes a still-transient PPA delivery failure's own reason, preserving it rather than flattening to one generic message - a TLS-handshake failure names the handshake, a timeout names the budget, a 5xx names the status. */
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

/** Logs an already-resolved outcome and records its metric. Split out so `createIngestionHandler`/`resolveOutcome` can interleave retry/park logic between computing an outcome and logging it. */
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
