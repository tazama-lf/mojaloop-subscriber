// SPDX-License-Identifier: Apache-2.0
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type { CircuitBreaker, FailureTransition } from './circuit-breaker.service';
import { buildEnvelopeFromKafkaValue, type EnvelopePipelineOutcome } from './envelope-pipeline.service';
import type { PpaCircuitBreaker } from './ppa-circuit-breaker.service';
import { computeBackoffMs } from './retry-backoff.service';
import type { Configuration } from '../interfaces/config.interface';
import type { EventEnvelope } from '../interfaces/event-envelope.interface';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../interfaces/kafka.interface';
import type { PublicKeyStore } from '../interfaces/jws.interface';
import type { Logger, LogContext } from '../interfaces/logger.interface';
import type { PiiSecretStore } from '../interfaces/pii.interface';
import type { PpaClient, PpaDeliveryResult } from '../interfaces/ppa.interface';

/** `createIngestionHandler`'s own dependencies, bundled (`@typescript-eslint/max-params` - six positional arguments is exactly the kind of call site `EnvelopePipelineDeps` already models this same way, one layer down). */
export interface IngestionHandlerDeps {
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly keyStore: PublicKeyStore;
  readonly secretStore: PiiSecretStore;
  readonly piiRetry: Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly breaker: CircuitBreaker;
  readonly ppaClient: PpaClient;
  readonly ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>;
  readonly ppaBreaker: PpaCircuitBreaker;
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
 * two, and both of those two now fully implement N1** ("commit only on PPA
 * HTTP 200", engineering-rules.md §1) rather than the interim uniform-pause
 * placeholder earlier sessions of this phase built. A `forwarded` outcome's
 * `ppaClient.deliver` result is classified into exactly three behaviours,
 * matching `core-knowledge.md` §3.5's own table:
 *
 * - **`success`** - advances, same as before.
 * - **`client-error` (4xx) - permanent.** Retried never (`isPpaTransient`
 *   excludes it from `runPpaRetryBurst`); logged in full
 *   (`logPpaPermanentRejection`) and advanced immediately - retrying a
 *   malformed envelope cannot fix it, and pausing on it would block every
 *   later, unrelated event on the same partition for no reason (US-MLA-07's
 *   own AC).
 * - **Transient (5xx, timeout, TLS-handshake failure, network-error -
 *   `isPpaTransient`'s own comment)** - retried in place first
 *   (`runPpaRetryBurst`, up to `ppaRetry.maxRetries` attempts, backoff plus
 *   genuine jitter, offset withheld throughout); if still transient once
 *   that burst is exhausted, the event is **parked** and the partition
 *   **paused**, handed off to a detached, `ppaBreaker`-tracked reprobe loop
 *   (`parkAndReprobePpa`) that periodically retries the same event and
 *   resumes the partition once it resolves - mirroring the PII secret's own
 *   `parkAndReprobe` below, with one deliberate scope difference:
 *   `ppaBreaker` (`PpaCircuitBreaker`) counts consecutive failures **per
 *   partition**, not process-wide, since a PPA-side issue can genuinely be
 *   localized to what one corridor's own envelopes trigger, unlike the PII
 *   secret's single, uniformly-shared resource
 *   (`circuit-breaker.service.ts`'s own comment has the full reasoning for
 *   both scopes).
 *
 * `pii-secret-unavailable` is the pipeline's other transient exception,
 * ahead of `forwarded` ever being reached - COMESA's fail-mode answer
 * (`plan.md` §7.1 #1, gate item #1 in `continue - before phase 5.md` §2)
 * reclassifies a tokenization failure from permanent (skip once, log,
 * advance) to transient (retry, park, feed a breaker, offset withheld),
 * mirrored here at CCH's explicit request "for consistency" rather than
 * waiting for Phase 5 to exist - and Phase 5's own PPA mechanism above is
 * what that mirroring was building toward.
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
    const { kafka, logger, keyStore, secretStore, piiRetry, breaker, ppaClient, ppaRetry, ppaBreaker } = deps;
    // Hoisted above the `try` (not `const` inside it) so the `catch` below
    // can still attach it to the one log line an unhandled exception
    // produces (Phase 6, `plan.md` §9: "every line carries `correlationId`").
    // `randomUUID()` itself does not throw in practice, so `undefined` here
    // is never actually observed - it exists only so a future failure ahead
    // of that call cannot silently drop the field from the catch's own log.
    let correlationId: string | undefined;
    try {
      correlationId = randomUUID();
      const timestamp = new Date().toISOString();
      // The `!` is needed only here, inside a closure: TypeScript does not
      // carry a `let` variable's narrowing into a nested function body,
      // since `attempt` can be invoked again later (by `runRetryBurst`,
      // `parkAndReprobe`) at a point the compiler cannot statically relate
      // back to this assignment - every other read of `correlationId`
      // below, at the top level of this same block, narrows to `string`
      // without one.
      const attempt = (): EnvelopePipelineOutcome =>
        buildEnvelopeFromKafkaValue(message.value, { keyStore, secretStore, correlationId: correlationId!, timestamp });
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
          const parked: PiiUnavailableOutcome = outcome;
          parkAndReprobe({
            attempt,
            message,
            at,
            correlationId,
            eventType: parked.eventType,
            kafka,
            logger,
            config: piiRetry,
            breaker,
          });
          return;
        }
      }

      if (outcome.outcome === 'forwarded') {
        // N1 / `plan.md` §8: "commit only on PPA HTTP 200." See this
        // function's own module comment for the full three-way
        // classification - `success` falls through to the normal advance
        // below, `client-error` logs and advances immediately, and a
        // still-transient result after the retry burst parks the event and
        // hands off to `parkAndReprobePpa`.
        let delivery = await ppaClient.deliver(outcome.envelope);
        if (isPpaTransient(delivery)) {
          delivery = await runPpaRetryBurst(delivery, outcome.envelope, ppaClient, ppaRetry);
        }

        if (delivery.outcome === 'client-error') {
          logPpaPermanentRejection(delivery, outcome.envelope, at, logger);
          await kafka.advance(message.partition, message.offset);
          return;
        }

        if (isPpaTransient(delivery)) {
          // Exhausted the blocking burst above, still transient. Hand off
          // to the detached reprobe loop and return *without* advancing -
          // deliberately not awaited here, the same reasoning
          // `parkAndReprobe`'s own comment gives for the PII secret: an
          // outage of unknown duration must not block this eachMessage
          // call, which would starve kafkajs's heartbeat on this partition.
          parkAndReprobePpa({
            envelope: outcome.envelope,
            delivery,
            message,
            at,
            kafka,
            logger,
            ppaClient,
            reprobeIntervalMs: ppaRetry.reprobeIntervalMs,
            breaker: ppaBreaker,
          });
          return;
        }
        // delivery.outcome === 'success' - falls through to the normal advance below.
      }

      logResolvedOutcome(outcome, message, correlationId, logger);
      await kafka.advance(message.partition, message.offset);
    } catch (err) {
      // The port's own contract (`kafka.interface.ts`): onMessage must
      // never let an exception escape. An advance failure here is a broker
      // problem, not a record problem - surfaced loudly, not retried by
      // this handler (kafkajs's own reconnect logic, Phase 0, is what
      // recovers the connection; this handler has no retry loop of its own
      // to run for anything other than the PII-secret case above).
      // No `eventType` here, deliberately: this catch's whole point is that
      // something failed before this record's own outcome could be resolved
      // at all, so there is genuinely nothing to attach.
      logger.error(`Unhandled failure processing partition ${String(message.partition)} offset ${message.offset}`, err, {
        correlationId,
        serviceOperation: 'ingestion.unhandled',
      });
    }
  };

type SkippedOutcome = Extract<EnvelopePipelineOutcome, { outcome: 'skipped' }>;
/**
 * **Not `Extract<SkippedOutcome, { reason: 'pii-secret-unavailable' }>`** -
 * a real, latent bug this Phase 6 work found by inspection, not by a test
 * failing (nothing before this phase ever read a field off the narrowed
 * type, so it stayed silent). `SkippedOutcome` is a *single* object type
 * whose `reason` field is typed as the whole `EnvelopeSkipReason` union -
 * it is not itself a union of one differently-shaped member per reason.
 * `Extract<T, U>` only distributes usefully when `T` is a union; against a
 * single object type it reduces to "is T assignable to U", and
 * `EnvelopeSkipReason` is not assignable to the literal
 * `'pii-secret-unavailable'`, so that spelling silently resolved to
 * `never` - invisible for as long as nothing accessed a property specific
 * to the narrowed type (`isPiiUnavailable`'s own type-guard annotation
 * asked TypeScript to trust it regardless). It surfaced the moment this
 * phase's own correlationId/eventType threading tried to read
 * `.eventType` off a value of the (secretly-`never`) narrowed type.
 * Intersecting instead - `SkippedOutcome & { reason: '...' }` - narrows
 * the `reason` field correctly, since intersecting a union with one of
 * its own literal members collapses to that literal rather than `never`.
 */
type PiiUnavailableOutcome = SkippedOutcome & { reason: 'pii-secret-unavailable' };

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
  breaker: CircuitBreaker,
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
type PpaTransientResult = Exclude<PpaDeliveryResult, { outcome: 'success' } | { outcome: 'client-error' }>;
/** The complement of `PpaTransientResult` - a delivery that is resolved, one way or the other, and has nothing left to retry. */
type PpaResolvedResult = Exclude<PpaDeliveryResult, PpaTransientResult>;

const isPpaTransient = (delivery: PpaDeliveryResult): delivery is PpaTransientResult =>
  delivery.outcome !== 'success' && delivery.outcome !== 'client-error';

/**
 * The blocking retry sequence for one `forwarded` event's own PPA delivery -
 * up to `config.maxRetries` further attempts beyond the one already made,
 * exponential backoff with genuinely random jitter under 1s/2s/4s ceilings
 * (`retry-backoff.service.ts`), mirroring `runRetryBurst` above (itself
 * built to mirror this shape's own recommended default, `plan.md` §8.1
 * #2 - the two now mirror each other in both directions). Blocking
 * `eachMessage` for this short a sequence is the same accepted trade-off
 * `runRetryBurst`'s own comment explains for the PII secret. `parkAndReprobePpa`
 * takes over once this is exhausted and the result is still transient,
 * specifically so an outage of *unknown* duration never blocks `eachMessage`
 * the same way - the same division of labour `runRetryBurst`/`parkAndReprobe`
 * already establish for the PII secret.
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
 * queue). The message itself is the caller's own - shared by the PII
 * secret's process-wide breaker and PPA's per-partition one below, which
 * word the same escalation differently (one names no partition since it
 * affects all of them equally; the other names the specific partition that
 * tripped).
 */
const logTripIfJust = (transition: FailureTransition, message: string, logger: Logger, context: LogContext): void => {
  if (transition.justTripped) {
    logger.error(message, undefined, context);
  }
};

interface ParkParams {
  readonly attempt: () => EnvelopePipelineOutcome;
  readonly message: ConsumedMessage;
  readonly at: string;
  /** The one record whose exhausted retry burst triggered this park - attached to every log line below, including the breaker-trip line, since it is the concrete event that pushed the counter over its threshold. */
  readonly correlationId: string;
  /** `undefined` when Phase 2's own classification never resolved one before the PII check ran (structurally impossible for the PII-secret path today, since tokenization only runs once classification already succeeded - kept optional rather than required so this type does not overstate what every caller can supply). */
  readonly eventType?: string;
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly config: Pick<Configuration['pii'], 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly breaker: CircuitBreaker;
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
  const { attempt, message, at, correlationId, eventType, kafka, logger, config, breaker } = params;
  const context: LogContext = { correlationId, eventType, serviceOperation: 'ingestion.pii' };

  const burstTransition = breaker.recordFailure();
  logger.error(
    `PII secret store still unavailable after retrying at ${at} - parking event, pausing partition ${String(message.partition)} until it recovers`,
    undefined,
    context,
  );
  logTripIfJust(
    burstTransition,
    `Circuit breaker tripped: ${String(burstTransition.consecutiveFailures)} consecutive PII secret failures - consumption paused on the affected partition(s) pending recovery`,
    logger,
    context,
  );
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
          logger.error(`Failed to advance offset for a recovered parked event at ${at} - will retry`, err, context);
          setTimeout(() => {
            reprobe();
          }, config.reprobeIntervalMs);
          return;
        }

        const transition = breaker.recordSuccess();
        if (transition.justRecovered) {
          logger.log(
            `PII secret store recovered at ${at} - circuit breaker reset, resuming partition ${String(message.partition)}`,
            context,
          );
        }
        logResolvedOutcome(outcome, message, correlationId, logger);
        kafka.resume(message.partition);
        return;
      }

      const failureTransition = breaker.recordFailure();
      logTripIfJust(
        failureTransition,
        `Circuit breaker tripped: ${String(failureTransition.consecutiveFailures)} consecutive PII secret failures - consumption paused on the affected partition(s) pending recovery`,
        logger,
        context,
      );
    } catch (err) {
      logger.error(`Unhandled failure reprobing a parked event at ${at}`, err, context);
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
/**
 * **No `eventType` anywhere in this function, deliberately** - every reason
 * handled here fires *before* Phase 2's own classification ever resolves
 * one (`ingestion.service.ts`'s own `processRecord`: `unreadable` fails at
 * parsing, `fx-quote-rejected`/`egress` are decided before classification
 * runs at all, and `unclassifiable`/`party-lookup` *are* classification's own
 * outcome, not a case where it succeeded). Passing a fabricated value would
 * misrepresent exactly the gap `envelope-pipeline.service.ts`'s own comment
 * on `EnvelopePipelineOutcome` names for the reasons that *do* have one.
 */
const logIngestionSkip = (outcome: SkippedOutcome, at: string, correlationId: string, logger: Logger): void => {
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
/**
 * **`eventType` *is* known for every reason handled here**, unlike
 * `logIngestionSkip` above - Phase 2's classification already succeeded by
 * the time any of these five fire (`envelope-pipeline.service.ts`'s own
 * comment on `EnvelopePipelineOutcome`); `outcome.eventType` is threaded
 * straight through rather than re-derived.
 */
const logEnvelopeSkip = (outcome: SkippedOutcome, at: string, correlationId: string, logger: Logger): void => {
  const base: LogContext = { correlationId, eventType: outcome.eventType, serviceOperation: 'ingestion.envelope' };
  switch (outcome.reason) {
    case 'missing-signature':
      // US-MLA-05 AC: "logged as a security event, alert raised" - `SECURITY`
      // marks the log line so it is greppable/routable distinctly from an
      // ordinary error, pending Phase 6's real alert channel (plan.md §9).
      logger.error(`SECURITY: missing FSPIOP-Signature at ${at}`, undefined, { ...base, serviceOperation: 'ingestion.jws' });
      return;
    case 'invalid-signature':
      // Same permanent-failure, security-alert shape as a missing header
      // (US-MLA-05 AC) - key mismatch and tampered body are not
      // distinguished from each other in the alert, only from a
      // key-source outage (below), which is the one distinction this
      // story requires.
      logger.error(`SECURITY: invalid FSPIOP-Signature at ${at}: ${outcome.detail}`, undefined, {
        ...base,
        serviceOperation: 'ingestion.jws',
      });
      return;
    case 'key-source-unavailable':
      // Deliberately NOT logged as a security event: this is an
      // infrastructure fault, not evidence of a forged or tampered event.
      // Conflating the two is exactly the failure mode US-MLA-05 names -
      // an outage silently manifesting as "every event has an invalid
      // signature."
      logger.error(`Public-key store unavailable at ${at}: ${outcome.detail}`, undefined, { ...base, serviceOperation: 'ingestion.jws' });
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
 * this is the one place a `client-error` result is logged.
 */
const logPpaPermanentRejection = (
  delivery: Extract<PpaDeliveryResult, { outcome: 'client-error' }>,
  envelope: EventEnvelope,
  at: string,
  logger: Logger,
): void => {
  logger.error(
    `PPA rejected the envelope at ${at} with HTTP ${String(delivery.status)} - permanent, advancing. Envelope: ${JSON.stringify(envelope)}`,
    undefined,
    { correlationId: envelope.correlationId, eventType: envelope.eventType, serviceOperation: 'ingestion.ppa-delivery' },
  );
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
 * elsewhere in this file, so a case for either here would be dead code no
 * test could honestly reach (engineering-rules.md §5).
 */
const describePpaFailure = (delivery: PpaTransientResult): string => {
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

interface PpaParkParams {
  readonly envelope: EventEnvelope;
  /** The retry burst's own final, still-transient result - describing *why* this event is being parked is `parkAndReprobePpa`'s own first log line, not something it has to re-derive. */
  readonly delivery: PpaTransientResult;
  readonly message: ConsumedMessage;
  readonly at: string;
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly ppaClient: PpaClient;
  readonly reprobeIntervalMs: number;
  readonly breaker: PpaCircuitBreaker;
}

/**
 * The parked-event path for a PPA delivery whose own retry burst
 * (`runPpaRetryBurst`) exhausted still transient (`plan.md` §8's own
 * "retry exhaustion and circuit breaking are two coordinated mechanisms,
 * not one" / "every pause paired with a re-probe" checklist items) -
 * mirrors `parkAndReprobe` above for the PII secret almost exactly; see
 * that function's own comment for the shared reasoning (detached from
 * `eachMessage`, never relies on Kafka redelivery, owns its own
 * uncaught-exception discipline). Differences, both deliberate:
 *
 * - **Retries the envelope directly** (`ppaClient.deliver(envelope)`), not
 *   a recomputed `attempt()` - the envelope is already built; a PPA
 *   delivery failure has nothing upstream of it left to recompute, unlike
 *   the PII case where the whole pipeline decision is cheap to re-run.
 * - **A reprobe result is checked with `isPpaTransient`, not a boolean
 *   flip** - a reprobe can resolve three ways, not two: a genuine
 *   `success`, a `client-error` surfacing now that PPA is reachable again
 *   (logged via `logPpaPermanentRejection`, exactly as if it had happened
 *   on the very first attempt - R-22/US-MLA-07's own AC draws no
 *   distinction), or still transient. **Both `success` and `client-error`
 *   resume the partition and reset the breaker** - a 4xx is itself proof
 *   PPA is responding normally again, even though this specific envelope
 *   is permanently rejected, so there is nothing left to keep this
 *   partition paused for.
 * - **`breaker` is `PpaCircuitBreaker`, scoped per partition** - every call
 *   below passes `message.partition` - unlike the PII secret's single
 *   process-wide instance (`circuit-breaker.service.ts`'s own comment has
 *   the full reasoning for both scopes).
 */
const parkAndReprobePpa = (params: PpaParkParams): void => {
  const { envelope, delivery, message, at, kafka, logger, ppaClient, reprobeIntervalMs, breaker } = params;
  const { partition } = message;
  // The envelope already carries both fields - nothing to thread through
  // separately the way the PII secret's own `parkAndReprobe` needs
  // `ParkParams.correlationId`/`eventType` (its own path has no envelope
  // yet at the point it parks).
  const context: LogContext = {
    correlationId: envelope.correlationId,
    eventType: envelope.eventType,
    serviceOperation: 'ingestion.ppa-delivery',
  };

  const burstTransition = breaker.recordFailure(partition);
  logger.error(
    `${describePpaFailure(delivery)} at ${at} after retrying - parking event, pausing partition ${String(partition)} until it recovers`,
    undefined,
    context,
  );
  logTripIfJust(
    burstTransition,
    `Circuit breaker tripped for partition ${String(partition)}: ${String(burstTransition.consecutiveFailures)} consecutive PPA delivery failures - consumption paused on this partition pending recovery`,
    logger,
    context,
  );
  kafka.pause(partition);

  const resolvePartition = async (result: PpaResolvedResult): Promise<void> => {
    try {
      await kafka.advance(message.partition, message.offset);
    } catch (err) {
      // A broker problem, not a PPA problem (the same class the top-level
      // handler's own catch treats as "surfaced loudly, not retried by
      // this handler" elsewhere) - reprobing again on the same timer
      // retries the commit along with everything else, rather than
      // inventing a second, bespoke retry policy for it.
      logger.error(`Failed to advance offset for a recovered parked event at ${at} - will retry`, err, context);
      setTimeout(() => {
        reprobe();
      }, reprobeIntervalMs);
      return;
    }

    const transition = breaker.recordSuccess(partition);
    if (transition.justRecovered) {
      logger.log(`PPA recovered at ${at} - circuit breaker reset, resuming partition ${String(partition)}`, context);
    }
    if (result.outcome === 'success') {
      logger.log(`Forwarded ${envelope.eventType} (id=${envelope.id}) at ${at}`, context);
    } else {
      logPpaPermanentRejection(result, envelope, at, logger);
    }
    kafka.resume(partition);
  };

  const reprobe = async (): Promise<void> => {
    try {
      const result = await ppaClient.deliver(envelope);

      if (!isPpaTransient(result)) {
        await resolvePartition(result);
        return;
      }

      const failureTransition = breaker.recordFailure(partition);
      logTripIfJust(
        failureTransition,
        `Circuit breaker tripped for partition ${String(partition)}: ${String(failureTransition.consecutiveFailures)} consecutive PPA delivery failures - consumption paused on this partition pending recovery`,
        logger,
        context,
      );
    } catch (err) {
      logger.error(`Unhandled failure reprobing a parked event at ${at}`, err, context);
    }
    setTimeout(() => {
      reprobe();
    }, reprobeIntervalMs);
  };

  setTimeout(() => {
    reprobe();
  }, reprobeIntervalMs);
};

const PHASE_2_SKIP_REASONS: ReadonlySet<string> = new Set(['unreadable', 'fx-quote-rejected', 'unclassifiable', 'egress', 'party-lookup']);

/** Logs an already-resolved outcome. Split out from the old `logOutcome` so `createIngestionHandler` can interleave the retry/park logic between computing an outcome and logging it. */
const logResolvedOutcome = (outcome: EnvelopePipelineOutcome, message: ConsumedMessage, correlationId: string, logger: Logger): void => {
  const at = `partition ${String(message.partition)} offset ${message.offset}`;

  if (outcome.outcome === 'forwarded') {
    logger.log(`Forwarded ${outcome.envelope.eventType} (id=${outcome.envelope.id}) at ${at}`, {
      correlationId: outcome.envelope.correlationId,
      eventType: outcome.envelope.eventType,
      serviceOperation: 'ingestion.ppa-delivery',
    });
    return;
  }

  if (PHASE_2_SKIP_REASONS.has(outcome.reason)) {
    logIngestionSkip(outcome, at, correlationId, logger);
    return;
  }
  logEnvelopeSkip(outcome, at, correlationId, logger);
};
