// SPDX-License-Identifier: Apache-2.0
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { buildEnvelopeFromKafkaValue, type EnvelopePipelineOutcome } from './envelope-pipeline.service';
import type { PiiCircuitBreaker, FailureTransition } from './pii-circuit-breaker.service';
import { computeBackoffMs } from './retry-backoff.service';
import type { Configuration } from '../interfaces/config.interface';
import type { EventEnvelope } from '../interfaces/event-envelope.interface';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../interfaces/kafka.interface';
import type { PublicKeyStore } from '../interfaces/jws.interface';
import type { Logger } from '../interfaces/logger.interface';
import type { PiiSecretStore } from '../interfaces/pii.interface';
import type { PpaClient, PpaDeliveryResult } from '../interfaces/ppa.interface';

/** `createIngestionHandler`'s own dependencies, bundled (`@typescript-eslint/max-params` - six positional arguments is exactly the kind of call site `EnvelopePipelineDeps` already models this same way, one layer down). */
export interface IngestionHandlerDeps {
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly keyStore: PublicKeyStore;
  readonly secretStore: PiiSecretStore;
  readonly piiRetry: Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly breaker: PiiCircuitBreaker;
  readonly ppaClient: PpaClient;
  readonly ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs'>;
}

/**
 * Wires Phase 3's per-record decision (`buildEnvelopeFromKafkaValue`,
 * `envelope-pipeline.service.ts`, itself built on Phase 2's
 * `processRecord`) to the I/O effects this layer owns: generating the two
 * values a pure builder cannot (`correlationId`, `timestamp`), logging the
 * outcome, and advancing the Kafka offset. "Orchestration where it must be"
 * - the other half of `services/`'s job alongside pure functions
 * (engineering-rules.md §2.1). `correlationId` is a fresh UUID per event,
 * **never** `message.key` - Mojoloop's `traceId` is not transaction-scoped
 * (core-knowledge.md §2.6) and V10 (`plan.md` §12) settles UUID over ULID.
 *
 * **The offset is advanced unconditionally here for every outcome except
 * two.** N1 ("commit only on PPA HTTP 200", engineering-rules.md §1) now
 * governs a `forwarded` outcome: `ppaClient.deliver` is called, and the
 * offset advances only on its `success` result (`plan.md` §8's own
 * "Offset advances only on HTTP 200. Nothing else." checklist item). A
 * transient delivery result (5xx, timeout, TLS-handshake failure,
 * network-error - `isPpaTransient`'s own comment) is retried in place, up
 * to `ppaRetry.maxRetries` times with backoff and jitter
 * (`runPpaRetryBurst`, mirroring `runRetryBurst` below), still without
 * advancing. **Once that burst is exhausted - or immediately, for the one
 * permanent outcome (4xx) - the partition pauses instead, uniformly, for
 * now.** `plan.md` §8's own checklist keeps the 4xx-advances exception and
 * the circuit breaker as separate, not-yet-built items - a paused
 * partition here has no re-probe of its own yet (that is the breaker's
 * job), and a 4xx pauses rather than advancing (its own future item).
 * Pausing rather than simply skipping the advance is not optional even at
 * this intermediate stage: without it, `eachMessage` would move on to the
 * partition's next record, and a *later* record's own successful delivery
 * would commit an offset past this one's still-unacknowledged failure -
 * silently losing it on a restart. `pii-secret-unavailable` is the other
 * exception, ahead of Phase 5's own PPA equivalent - COMESA's fail-mode
 * answer (`plan.md` §7.1 #1, gate item #1 in `continue - before phase
 * 5.md` §2) reclassifies a tokenization failure from permanent (skip once,
 * log, advance) to transient (retry, park, feed a breaker, offset
 * withheld) - the same `engineering-rules.md` §6.1 category PPA 5xx/timeout
 * uses, mirrored here at CCH's explicit request "for consistency" rather
 * than waiting for Phase 5 to exist.
 *
 * **No dedicated alert channel exists yet** (Phase 6, plan.md §9) - a
 * missing/invalid signature, or a PII secret failure, logs at `error` with
 * a marker, which is the honest interim equivalent of "security log, alert
 * raised" / "alert raised" until a real alert channel exists; this is not
 * claimed as a wired alert.
 */
export const createIngestionHandler =
  (deps: IngestionHandlerDeps): MessageHandler =>
  async (message: ConsumedMessage): Promise<void> => {
    const { kafka, logger, keyStore, secretStore, piiRetry, breaker, ppaClient, ppaRetry } = deps;
    try {
      const correlationId = randomUUID();
      const timestamp = new Date().toISOString();
      const attempt = (): EnvelopePipelineOutcome =>
        buildEnvelopeFromKafkaValue(message.value, { keyStore, secretStore, correlationId, timestamp });
      const at = `partition ${String(message.partition)} offset ${message.offset}`;

      let outcome = attempt();

      if (isPiiUnavailable(outcome)) {
        outcome = await runRetryBurst(outcome, attempt, piiRetry, breaker);

        if (isPiiUnavailable(outcome)) {
          // Exhausted the blocking burst above. Hand off to the detached
          // reprobe loop and return *without* advancing - deliberately not
          // awaited here. See parkAndReprobe's own comment for why: an
          // outage of unknown duration must not block this eachMessage call,
          // which would starve kafkajs's heartbeat on this partition.
          parkAndReprobe({ attempt, message, at, kafka, logger, config: piiRetry, breaker });
          return;
        }
      }

      if (outcome.outcome === 'forwarded') {
        // N1 / `plan.md` §8: "commit only on PPA HTTP 200." A transient
        // result is retried in place (`runPpaRetryBurst`) before falling
        // through to the pause below; the 4xx-advances exception and the
        // circuit breaker are still the next checklist items - see this
        // function's own module comment for why every outcome that reaches
        // the pause below does so uniformly in the meantime, rather than
        // silently letting a later offset advance past this one's
        // unacknowledged delivery.
        let delivery = await ppaClient.deliver(outcome.envelope);
        if (isPpaTransient(delivery)) {
          delivery = await runPpaRetryBurst(delivery, outcome.envelope, ppaClient, ppaRetry);
        }
        if (delivery.outcome !== 'success') {
          logPpaDeliveryFailure(delivery, at, logger);
          kafka.pause(message.partition);
          return;
        }
      }

      logResolvedOutcome(outcome, message, logger);
      await kafka.advance(message.partition, message.offset);
    } catch (err) {
      // The port's own contract (`kafka.interface.ts`): onMessage must
      // never let an exception escape. An advance failure here is a broker
      // problem, not a record problem - surfaced loudly, not retried by
      // this handler (kafkajs's own reconnect logic, Phase 0, is what
      // recovers the connection; this handler has no retry loop of its own
      // to run for anything other than the PII-secret case above).
      logger.error(`Unhandled failure processing partition ${String(message.partition)} offset ${message.offset}`, err, 'ingestion');
    }
  };

type SkippedOutcome = Extract<EnvelopePipelineOutcome, { outcome: 'skipped' }>;
type PiiUnavailableOutcome = Extract<SkippedOutcome, { reason: 'pii-secret-unavailable' }>;

const isPiiUnavailable = (outcome: EnvelopePipelineOutcome): outcome is PiiUnavailableOutcome =>
  outcome.outcome === 'skipped' && outcome.reason === 'pii-secret-unavailable';

/**
 * The initial, blocking retry sequence for one event - up to
 * `config.maxRetries` further attempts beyond the one already made,
 * exponential backoff with genuinely random jitter under 1s/2s/4s ceilings
 * (`retry-backoff.service.ts`), matching `plan.md` §7.1 #1's "mirror the
 * existing MLA→PPA shape" recommendation. Blocking `eachMessage` for this
 * short a sequence (low seconds under the default config) is safe and far
 * simpler than pausing/resuming for it - kafkajs's own session-timeout
 * default is well above this. `parkAndReprobe` takes over once this is
 * exhausted, specifically so an outage of *unknown* duration never blocks
 * `eachMessage` the same way.
 *
 * A success partway through resets the breaker (`recordSuccess`) - this
 * event never reached the point of counting as one of the breaker's
 * consecutive failures, so there is nothing to log here beyond the normal
 * outcome logging the caller already does for a `forwarded` result.
 */
const runRetryBurst = async (
  initialOutcome: PiiUnavailableOutcome,
  attempt: () => EnvelopePipelineOutcome,
  config: Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs'>,
  breaker: PiiCircuitBreaker,
): Promise<EnvelopePipelineOutcome> => {
  let outcome: EnvelopePipelineOutcome = initialOutcome;
  for (let attemptNumber = 1; attemptNumber <= config.maxRetries; attemptNumber += 1) {
    await delay(computeBackoffMs(attemptNumber, { baseMs: config.retryBaseMs }));
    outcome = attempt();
    if (!isPiiUnavailable(outcome)) {
      breaker.recordSuccess();
      return outcome;
    }
  }
  return outcome;
};

/**
 * `plan.md` §8's own checklist: "5xx / timeout / TLS-handshake failure ⇒
 * retry... TLS handshake failure treated as transient." A `client-error`
 * (4xx) is deliberately excluded - core-knowledge.md §3.5's own table:
 * "retrying a malformed envelope will not fix it" (US-MLA-07's AC).
 *
 * **`network-error` is included too, even though the story text only ever
 * names 5xx/timeout/TLS-handshake explicitly.** Nothing in the story or
 * `engineering-rules.md` §6.1 calls a bare connection failure (PPA's host
 * unreachable, DNS failure) *permanent* either - and treating it as
 * permanent would mean advancing the offset the moment PPA is entirely
 * down, the exact silent-data-loss failure mode this whole mechanism
 * exists to prevent, worse than any classified outcome the stories *do*
 * name. A reasoned default built against, not a guess buried in behaviour -
 * worth raising back to CCH/COMESA if a future FSD revision says otherwise.
 */
const isPpaTransient = (delivery: PpaDeliveryResult): boolean => delivery.outcome !== 'success' && delivery.outcome !== 'client-error';

/**
 * The blocking retry sequence for one `forwarded` event's own PPA delivery -
 * up to `config.maxRetries` further attempts beyond the one already made,
 * exponential backoff with genuinely random jitter under 1s/2s/4s ceilings
 * (`retry-backoff.service.ts`), mirroring `runRetryBurst` above (itself
 * built to mirror this shape's own recommended default, `plan.md` §8.1
 * #2 - the two now mirror each other in both directions). Blocking
 * `eachMessage` for this short a sequence is the same accepted trade-off
 * `runRetryBurst`'s own comment explains for the PII secret. **No
 * park/reprobe/breaker hand-off exists yet on exhaustion** - `plan.md` §8's
 * own next checklist items - the caller's own uniform pause is what runs
 * once this returns a still-transient result.
 *
 * The loop condition re-checks `isPpaTransient` every iteration, not just
 * the attempt count: a `client-error` arriving on a retry (PPA rejecting
 * the envelope only once it stops timing out, say) must stop the burst
 * immediately rather than spend its remaining attempts retrying a
 * permanent failure, the same reason `runRetryBurst` above checks its own
 * outcome, not just a counter.
 */
const runPpaRetryBurst = async (
  initialDelivery: PpaDeliveryResult,
  envelope: EventEnvelope,
  ppaClient: PpaClient,
  config: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs'>,
): Promise<PpaDeliveryResult> => {
  let delivery = initialDelivery;
  for (let attemptNumber = 1; attemptNumber <= config.maxRetries && isPpaTransient(delivery); attemptNumber += 1) {
    await delay(computeBackoffMs(attemptNumber, { baseMs: config.retryBaseMs }));
    delivery = await ppaClient.deliver(envelope);
  }
  return delivery;
};

/**
 * Logs the breaker's escalation from an informational "this one event is
 * parked" state to a systemic "consumption is halting" one - exactly once,
 * on the transition, never repeated on every subsequent failed reprobe
 * (`engineering-rules.md` §6.2: "distinguish parked from dead" - MLA has no
 * DLQ, so the equivalent escalation here is alert severity, not a different
 * queue).
 */
const logTripIfJust = (transition: FailureTransition, logger: Logger): void => {
  if (transition.justTripped) {
    logger.error(
      `Circuit breaker tripped: ${String(transition.consecutiveFailures)} consecutive PII secret failures - consumption paused on the affected partition(s) pending recovery`,
      undefined,
      'ingestion',
    );
  }
};

interface ParkParams {
  readonly attempt: () => EnvelopePipelineOutcome;
  readonly message: ConsumedMessage;
  readonly at: string;
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly config: Pick<Configuration['pii'], 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly breaker: PiiCircuitBreaker;
}

/**
 * The parked-event path (`plan.md` §7.1 #1; US-MLA-07's own "retry
 * exhaustion parks the event... MLA continues periodically retrying this
 * same paused event", mirrored here for the PII secret rather than PPA).
 *
 * **Deliberately detached from the `eachMessage` call that reached
 * exhaustion.** `createIngestionHandler` calls this synchronously and then
 * returns *without awaiting it* - kafkajs will not fetch this partition's
 * next message while it stays paused (below), so nothing is lost by
 * returning early, and doing so is what keeps kafkajs's own heartbeat
 * running for as long as the underlying outage lasts, however long that is.
 * Blocking `eachMessage` itself indefinitely instead would risk the broker
 * timing this consumer out of the group and forcing a spurious rebalance -
 * exactly the failure mode `consumer.pause()` exists to avoid.
 *
 * **Never relies on Kafka redelivering the parked message.** Once
 * `eachMessage` returns, kafkajs's own internal fetch position for this
 * partition has already moved past this offset, whether or not it was
 * committed - `pause()`/`resume()` govern *future* fetches, not replay of
 * an already-delivered message. This function therefore holds the message's
 * own data in closure (via `attempt`) and retries directly against it,
 * calling `kafka.advance` itself once tokenization succeeds - nothing
 * upstream does that for the parked case.
 *
 * **Owns its own uncaught-exception discipline**, independently of
 * `createIngestionHandler`'s try/catch: this runs later, driven by
 * `setTimeout`, entirely outside that call's stack. An escape here is a
 * timer callback's own uncaught exception (fatal to the process), not a
 * message-processing failure any handler contract governs.
 */
const parkAndReprobe = (params: ParkParams): void => {
  const { attempt, message, at, kafka, logger, config, breaker } = params;

  const burstTransition = breaker.recordFailure();
  logger.error(
    `PII secret store still unavailable after retrying at ${at} - parking event, pausing partition ${String(message.partition)} until it recovers`,
    undefined,
    'ingestion',
  );
  logTripIfJust(burstTransition, logger);
  kafka.pause(message.partition);

  const reprobe = async (): Promise<void> => {
    try {
      const outcome = attempt();

      if (!isPiiUnavailable(outcome)) {
        try {
          await kafka.advance(message.partition, message.offset);
        } catch (err) {
          // A broker problem, not a PII-secret problem (the same class the
          // top-level handler's own catch treats as "surfaced loudly, not
          // retried by this handler" elsewhere) - reprobing again on the
          // same timer retries the commit along with everything else,
          // rather than inventing a second, bespoke retry policy for it.
          logger.error(`Failed to advance offset for a recovered parked event at ${at} - will retry`, err, 'ingestion');
          setTimeout(() => {
            reprobe();
          }, config.reprobeIntervalMs);
          return;
        }

        const transition = breaker.recordSuccess();
        if (transition.justRecovered) {
          logger.log(
            `PII secret store recovered at ${at} - circuit breaker reset, resuming partition ${String(message.partition)}`,
            'ingestion',
          );
        }
        logResolvedOutcome(outcome, message, logger);
        kafka.resume(message.partition);
        return;
      }

      logTripIfJust(breaker.recordFailure(), logger);
    } catch (err) {
      logger.error(`Unhandled failure reprobing a parked event at ${at}`, err, 'ingestion');
    }
    setTimeout(() => {
      reprobe();
    }, config.reprobeIntervalMs);
  };

  setTimeout(() => {
    reprobe();
  }, config.reprobeIntervalMs);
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
 */
const logIngestionSkip = (outcome: SkippedOutcome, at: string, logger: Logger): void => {
  switch (outcome.reason) {
    case 'unreadable':
      // "log, alert" (plan.md §5) - see the module comment on why this is error-level, not a wired alert.
      logger.error(`Unreadable record at ${at}: ${outcome.detail}`, undefined, 'ingestion');
      return;
    case 'fx-quote-rejected':
      // Must not read identically to the debug-level structural skips below (plan.md §5).
      logger.warn(`FX-quote rejected before the primary quote stage at ${at} - no message forwarded`, 'ingestion');
      return;
    case 'unclassifiable':
      // D2's own assumption is zero exceptions in every capture available - a real hit here is worth an operator's attention.
      logger.warn(`Unclassifiable record at ${at}`, 'ingestion');
      return;
    default:
      // 'egress' | 'party-lookup' - expected, not an error
      // (engineering-rules.md §6.1's "structural skip"): never logged above debug.
      logger.debug(`Skipped (${outcome.reason}) at ${at}`, 'ingestion');
  }
};

/**
 * Phase 3/4's own four remaining reasons (`envelope-pipeline.service.ts`) -
 * `pii-secret-unavailable` is deliberately **not** one of the explicit cases
 * here any more. `createIngestionHandler`'s retry/park/breaker path above
 * always intercepts that reason before any outcome reaches this dispatcher
 * (a success ends the retry burst before this is called at all; exhaustion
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
 */
const logEnvelopeSkip = (outcome: SkippedOutcome, at: string, logger: Logger): void => {
  switch (outcome.reason) {
    case 'missing-signature':
      // US-MLA-05 AC: "logged as a security event, alert raised" - `SECURITY`
      // marks the log line so it is greppable/routable distinctly from an
      // ordinary error, pending Phase 6's real alert channel (plan.md §9).
      logger.error(`SECURITY: missing FSPIOP-Signature at ${at}`, undefined, 'ingestion');
      return;
    case 'invalid-signature':
      // Same permanent-failure, security-alert shape as a missing header
      // (US-MLA-05 AC) - key mismatch and tampered body are not
      // distinguished from each other in the alert, only from a
      // key-source outage (below), which is the one distinction this
      // story requires.
      logger.error(`SECURITY: invalid FSPIOP-Signature at ${at}: ${outcome.detail}`, undefined, 'ingestion');
      return;
    case 'key-source-unavailable':
      // Deliberately NOT logged as a security event: this is an
      // infrastructure fault, not evidence of a forged or tampered event.
      // Conflating the two is exactly the failure mode US-MLA-05 names -
      // an outage silently manifesting as "every event has an invalid
      // signature."
      logger.error(`Public-key store unavailable at ${at}: ${outcome.detail}`, undefined, 'ingestion');
      return;
    case 'incomplete-envelope':
      logger.error(`Incomplete envelope at ${at}: ${outcome.detail}`, undefined, 'ingestion');
      return;
    default:
      // 'invalid-envelope-schema' - not expected to ever fire; see
      // envelope-pipeline.service.ts's own comment on why this check is
      // defensive, not load-bearing.
      logger.error(`Envelope failed schema validation at ${at}: ${outcome.detail}`, undefined, 'ingestion');
  }
};

/**
 * Logs a non-success `PpaClient.deliver` result, preserving each outcome's
 * own underlying reason rather than flattening to one generic message
 * (engineering-rules.md §6.2) - a TLS-handshake failure names the
 * handshake specifically (R-22: never folded into a generic 5xx message,
 * even though both drive the same retry path via `isPpaTransient`), a
 * timeout names the configured budget it breached, a 4xx/5xx names the
 * status. **Called only once retry is no longer in play** -
 * `createIngestionHandler`'s own call site runs `runPpaRetryBurst` first
 * for a transient result, so every delivery reaching this function has
 * either exhausted that burst or was permanent (4xx) from the start; every
 * branch here still pauses the partition and withholds the offset
 * uniformly - the 4xx-advances exception and the circuit breaker are
 * `plan.md` §8's own next, not-yet-built checklist items.
 */
const logPpaDeliveryFailure = (delivery: Exclude<PpaDeliveryResult, { outcome: 'success' }>, at: string, logger: Logger): void => {
  switch (delivery.outcome) {
    case 'client-error':
      logger.error(`PPA rejected the envelope at ${at} with HTTP ${String(delivery.status)} - pausing partition`, undefined, 'ingestion');
      return;
    case 'server-error':
      logger.error(`PPA returned HTTP ${String(delivery.status)} at ${at} - pausing partition`, undefined, 'ingestion');
      return;
    case 'timeout':
      logger.error(`PPA did not respond within ${String(delivery.timeoutMs)}ms at ${at} - pausing partition`, undefined, 'ingestion');
      return;
    case 'tls-handshake-failure':
      // R-22: names the handshake specifically, never folded into a generic 5xx message.
      logger.error(`PPA TLS handshake failed at ${at}: ${delivery.reason} - pausing partition`, undefined, 'ingestion');
      return;
    case 'network-error':
      logger.error(`PPA unreachable at ${at}: ${delivery.reason} - pausing partition`, undefined, 'ingestion');
  }
};

const PHASE_2_SKIP_REASONS: ReadonlySet<string> = new Set(['unreadable', 'fx-quote-rejected', 'unclassifiable', 'egress', 'party-lookup']);

/** Logs an already-resolved outcome. Split out from the old `logOutcome` so `createIngestionHandler` can interleave the retry/park logic between computing an outcome and logging it. */
const logResolvedOutcome = (outcome: EnvelopePipelineOutcome, message: ConsumedMessage, logger: Logger): void => {
  const at = `partition ${String(message.partition)} offset ${message.offset}`;

  if (outcome.outcome === 'forwarded') {
    logger.log(`Forwarded ${outcome.envelope.eventType} (id=${outcome.envelope.id}) at ${at}`, 'ingestion');
    return;
  }

  if (PHASE_2_SKIP_REASONS.has(outcome.reason)) {
    logIngestionSkip(outcome, at, logger);
    return;
  }
  logEnvelopeSkip(outcome, at, logger);
};
