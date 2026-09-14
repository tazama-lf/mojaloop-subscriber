// SPDX-License-Identifier: Apache-2.0
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type { CircuitBreaker } from './circuit-breaker.service';
import { buildEnvelopeFromKafkaValue, type EnvelopePipelineOutcome } from './envelope-pipeline.service';
import {
  describePpaFailure,
  logPpaPermanentRejection,
  logResolvedOutcome,
  logTripIfJust,
  type LogDeps,
} from './ingestion-outcome-logging.service';
import type { PpaCircuitBreaker } from './ppa-circuit-breaker.service';
import { computeBackoffMs } from './retry-backoff.service';
import type { Alert } from '../interfaces/alert.interface';
import type { Configuration } from '../interfaces/config.interface';
import type { EventEnvelope } from '../interfaces/event-envelope.interface';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../interfaces/kafka.interface';
import type { PublicKeyStore } from '../interfaces/jws.interface';
import type { Logger, LogContext } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';
import type { PiiSecretStore } from '../interfaces/pii.interface';
import type { PpaClient, PpaDeliveryResult } from '../interfaces/ppa.interface';

/** `createIngestionHandler`'s own dependencies, bundled to stay under the positional-args limit. */
export interface IngestionHandlerDeps {
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly metrics: Metrics;
  readonly alert: Alert;
  readonly keyStore: PublicKeyStore;
  readonly secretStore: PiiSecretStore;
  readonly piiRetry: Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly breaker: CircuitBreaker;
  readonly ppaClient: PpaClient;
  readonly ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>;
  readonly ppaBreaker: PpaCircuitBreaker;
}

/** A `PpaClient.deliver` call wrapped to also record the delivery-outcome metric - built once per message and threaded everywhere a delivery happens, so the metric is recorded exactly once per real HTTP round trip. */
type Deliver = (envelope: EventEnvelope) => Promise<PpaDeliveryResult>;

/** The four things that identify *which record* and *when*, bundled the same way `LogDeps` is. */
interface RecordContext {
  readonly message: ConsumedMessage;
  readonly at: string;
  readonly correlationId: string;
  readonly receivedAt: number;
}

/**
 * Wires the per-record pipeline decision (`buildEnvelopeFromKafkaValue`) to
 * the I/O effects this layer owns: generating the two values a pure builder
 * cannot (`correlationId`, `timestamp`), logging the outcome, recording
 * metrics, and advancing the Kafka offset. `correlationId` is a fresh UUID
 * per event, never `message.key`.
 *
 * **The offset is advanced unconditionally for every outcome except two -
 * "commit only on PPA HTTP 200".** A `forwarded` outcome's delivery is
 * classified into exactly three behaviours - `resolveOutcome` below is the
 * one place this classification happens, shared by both a fresh record and
 * one recovering from a PII park:
 *
 * - **`success`** - advances.
 * - **`client-error` (4xx) - permanent.** Never retried; logged in full and
 *   advanced immediately - retrying a malformed envelope cannot fix it, and
 *   pausing on it would block every later, unrelated event on the partition.
 * - **Transient (5xx, timeout, TLS-handshake failure, network-error)** -
 *   retried in place first (`runPpaRetryBurst`, offset withheld); if still
 *   transient once exhausted, the event is parked and the partition paused,
 *   handed off to a detached, `ppaBreaker`-tracked reprobe loop
 *   (`parkAndReprobePpa`) - `ppaBreaker` counts consecutive failures per
 *   partition, not process-wide, since a PPA-side issue can be localized to
 *   one corridor.
 *
 * `pii-secret-unavailable` is the pipeline's other transient exception,
 * ahead of `forwarded` ever being reached - a tokenization failure is
 * retried, parked, and fed to a breaker rather than skipped once and logged.
 * **A record recovering from a PII park still owes PPA a delivery** -
 * `parkAndReprobe`'s own reprobe hands the recovered outcome to
 * `resolveOutcome` for exactly this reason.
 *
 * Alert paths are wired alongside the `error`/`warn` log line each
 * condition already produces - the log line itself is not the alert; see
 * `clients/alert.client.ts` for what raising an alert actually does.
 */
export const createIngestionHandler =
  (deps: IngestionHandlerDeps): MessageHandler =>
  async (message: ConsumedMessage): Promise<void> => {
    const { kafka, logger, metrics, alert, keyStore, secretStore, piiRetry, breaker, ppaClient, ppaRetry, ppaBreaker } = deps;
    // Hoisted above the `try` so the `catch` below can still attach it to
    // the one log line an unhandled exception produces.
    let correlationId: string | undefined;
    try {
      correlationId = randomUUID();
      // Ack-latency clock start ("Kafka consume -> PPA HTTP 200 received").
      // Observed in `resolveOutcome` below, only on the branch that
      // actually confirms a 200.
      const receivedAt = Date.now();
      const timestamp = new Date().toISOString();
      const at = `partition ${String(message.partition)} offset ${message.offset}`;
      // The `!` is needed only here, inside a closure: TypeScript does not
      // carry a `let` variable's narrowing into a nested function body that
      // can be invoked again later (`runRetryBurst`, `parkAndReprobe`).
      const attempt = (): EnvelopePipelineOutcome =>
        buildEnvelopeFromKafkaValue(message.value, { keyStore, secretStore, correlationId: correlationId!, timestamp });
      // Every attempt that still comes back `pii-secret-unavailable` counts
      // as one tokenization failure - the initial call, every burst retry,
      // and every reprobe alike.
      const attemptAndRecord = (): EnvelopePipelineOutcome => {
        const outcome = attempt();
        if (isPiiUnavailable(outcome)) {
          metrics.incrementTokenizationFailure();
          alert.raiseTokenizationFailureAlert(`PII tokenization failed at ${at}`, {
            correlationId: correlationId!,
            eventType: outcome.eventType,
            serviceOperation: 'ingestion.pii',
          });
        }
        return outcome;
      };
      const deliver: Deliver = async (envelope) => {
        const result = await ppaClient.deliver(envelope);
        metrics.incrementDeliveryOutcome(result.outcome);
        return result;
      };

      let outcome = attemptAndRecord();

      if (isPiiUnavailable(outcome)) {
        outcome = await runRetryBurst(outcome, attemptAndRecord, piiRetry, { breaker, metrics });

        if (isPiiUnavailable(outcome)) {
          // Exhausted the blocking burst above. Hand off to the detached
          // reprobe loop and return without awaiting it - an outage of
          // unknown duration must not block this eachMessage call, which
          // would starve kafkajs's heartbeat on this partition.
          const parked: PiiUnavailableOutcome = outcome;
          parkAndReprobe({
            attempt: attemptAndRecord,
            message,
            at,
            correlationId,
            eventType: parked.eventType,
            receivedAt,
            kafka,
            logger,
            metrics,
            alert,
            config: piiRetry,
            breaker,
            deliver,
            ppaRetry,
            ppaBreaker,
          });
          return;
        }
      }

      await resolveOutcome(
        outcome,
        { message, at, correlationId, receivedAt },
        { kafka, logger, metrics, alert, deliver, ppaRetry, ppaBreaker },
      );
    } catch (err) {
      // onMessage must never let an exception escape. An advance failure
      // here is a broker problem, not a record problem - surfaced loudly,
      // not retried by this handler (kafkajs's own reconnect logic recovers
      // the connection). No `eventType`: something failed before this
      // record's own outcome could be resolved at all.
      logger.error(`Unhandled failure processing partition ${String(message.partition)} offset ${message.offset}`, err, {
        correlationId,
        serviceOperation: 'ingestion.unhandled',
      });
    }
  };

/**
 * The full three-way PPA delivery classification, factored out so it has
 * exactly one implementation - both the main handler (a fresh record) and
 * `parkAndReprobe`'s reprobe (one recovering from a PII park) resolve a
 * `forwarded` outcome through this same delivery/retry/park path, so a PII
 * recovery can never bypass PPA delivery.
 *
 * **Returns whether this record was fully settled here** (`true`: advanced
 * and done) **or handed off elsewhere** (`false`: parked under `ppaBreaker`,
 * which now owns pause/resume for this partition). `parkAndReprobe`'s own
 * reprobe uses this to decide whether *it* should resume the partition it
 * paused for the PII outage - only on a genuine settlement, never when the
 * record immediately re-parks under a still-failing PPA.
 */
const resolveOutcome = async (
  outcome: EnvelopePipelineOutcome,
  context: RecordContext,
  deps: LogDeps & {
    kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
    deliver: Deliver;
    ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>;
    ppaBreaker: PpaCircuitBreaker;
  },
): Promise<boolean> => {
  const { message, at, correlationId, receivedAt } = context;
  const { kafka, logger, metrics, alert, deliver, ppaRetry, ppaBreaker } = deps;

  if (outcome.outcome === 'forwarded') {
    // Commit only on PPA HTTP 200: `success` falls through to the normal
    // advance below, `client-error` logs and advances immediately, and a
    // still-transient result after the retry burst parks the event.
    let delivery = await deliver(outcome.envelope);
    if (isPpaTransient(delivery)) {
      delivery = await runPpaRetryBurst(delivery, outcome.envelope, deliver, ppaRetry);
    }

    if (delivery.outcome === 'client-error') {
      logPpaPermanentRejection(delivery, outcome.envelope, at, { logger, metrics, alert });
      await kafka.advance(message.partition, message.offset);
      return true;
    }

    if (isPpaTransient(delivery)) {
      // Exhausted the blocking burst above, still transient. Hand off to
      // the detached reprobe loop and return without advancing.
      // `parkAndReprobePpa` takes over pause/resume for this partition from
      // here - the caller must not resume on top of it.
      parkAndReprobePpa({
        envelope: outcome.envelope,
        delivery,
        message,
        at,
        receivedAt,
        kafka,
        logger,
        metrics,
        alert,
        deliver,
        reprobeIntervalMs: ppaRetry.reprobeIntervalMs,
        breaker: ppaBreaker,
      });
      return false;
    }
    // delivery.outcome === 'success'.
    metrics.observeAckLatencyMs(Date.now() - receivedAt);
  }

  logResolvedOutcome(outcome, message, correlationId, { logger, metrics, alert });
  await kafka.advance(message.partition, message.offset);
  return true;
};

type SkippedOutcome = Extract<EnvelopePipelineOutcome, { outcome: 'skipped' }>;
/**
 * Intersecting, not `Extract<SkippedOutcome, {...}>` - `SkippedOutcome` is a
 * single object type whose `reason` field spans the whole
 * `EnvelopeSkipReason` union, not itself a union of differently-shaped
 * members. `Extract` against a single object type collapses to `never`
 * here; intersecting narrows the `reason` field correctly instead.
 */
type PiiUnavailableOutcome = SkippedOutcome & { reason: 'pii-secret-unavailable' };

const isPiiUnavailable = (outcome: EnvelopePipelineOutcome): outcome is PiiUnavailableOutcome =>
  outcome.outcome === 'skipped' && outcome.reason === 'pii-secret-unavailable';

/**
 * The initial, blocking retry sequence for one event - up to
 * `config.maxRetries` further attempts, exponential backoff with genuinely
 * random jitter under 1s/2s/4s ceilings. Blocking `eachMessage` for this
 * short a sequence is safe and simpler than pausing/resuming for it -
 * kafkajs's own session-timeout default is well above this.
 * `parkAndReprobe` takes over once this is exhausted, so an outage of
 * *unknown* duration never blocks `eachMessage`.
 */
const runRetryBurst = async (
  initialOutcome: PiiUnavailableOutcome,
  attempt: () => EnvelopePipelineOutcome,
  config: Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs'>,
  deps: { breaker: CircuitBreaker; metrics: Metrics },
): Promise<EnvelopePipelineOutcome> => {
  const { breaker, metrics } = deps;
  let outcome: EnvelopePipelineOutcome = initialOutcome;
  for (let attemptNumber = 1; attemptNumber <= config.maxRetries; attemptNumber += 1) {
    await delay(computeBackoffMs(attemptNumber, { baseMs: config.retryBaseMs }));
    outcome = attempt();
    if (!isPiiUnavailable(outcome)) {
      breaker.recordSuccess();
      metrics.setPiiBreakerState(false);
      return outcome;
    }
  }
  return outcome;
};

/**
 * 5xx / timeout / TLS-handshake failure are retried; `client-error` (4xx) is
 * deliberately excluded - retrying a malformed envelope will not fix it.
 *
 * **`network-error` is included too.** Treating a bare connection failure
 * as permanent would advance the offset the moment PPA is entirely down -
 * the exact silent-data-loss failure mode this mechanism exists to prevent.
 */
export type PpaTransientResult = Exclude<PpaDeliveryResult, { outcome: 'success' } | { outcome: 'client-error' }>;
/** The complement of `PpaTransientResult` - a delivery that is resolved, one way or the other, with nothing left to retry. */
type PpaResolvedResult = Exclude<PpaDeliveryResult, PpaTransientResult>;

const isPpaTransient = (delivery: PpaDeliveryResult): delivery is PpaTransientResult =>
  delivery.outcome !== 'success' && delivery.outcome !== 'client-error';

/**
 * The blocking retry sequence for one `forwarded` event's own PPA delivery -
 * mirrors `runRetryBurst` above. `parkAndReprobePpa` takes over once this is
 * exhausted and the result is still transient.
 *
 * The loop condition re-checks `isPpaTransient` every iteration, not just
 * the attempt count: a `client-error` arriving on a retry must stop the
 * burst immediately rather than spend remaining attempts retrying a
 * permanent failure.
 *
 * Takes `deliver` (already wrapped to record the delivery-outcome metric),
 * not the raw `PpaClient` - every retry is a real HTTP round trip and counts.
 */
const runPpaRetryBurst = async (
  initialDelivery: PpaDeliveryResult,
  envelope: EventEnvelope,
  deliver: Deliver,
  config: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs'>,
): Promise<PpaDeliveryResult> => {
  let delivery = initialDelivery;
  for (let attemptNumber = 1; attemptNumber <= config.maxRetries && isPpaTransient(delivery); attemptNumber += 1) {
    await delay(computeBackoffMs(attemptNumber, { baseMs: config.retryBaseMs }));
    delivery = await deliver(envelope);
  }
  return delivery;
};

interface ParkParams {
  readonly attempt: () => EnvelopePipelineOutcome;
  readonly message: ConsumedMessage;
  readonly at: string;
  readonly correlationId: string;
  /** `undefined` when classification never resolved one before the PII check ran - not possible on today's path, kept optional so the type doesn't overstate what every caller can supply. */
  readonly eventType?: string;
  /** Ack-latency clock start, carried through so a recovered-and-delivered record's latency is still observed even though its own "consume" happened long before this reprobe tick. */
  readonly receivedAt: number;
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly metrics: Metrics;
  readonly alert: Alert;
  readonly config: Pick<Configuration['pii'], 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly breaker: CircuitBreaker;
  /** The PPA-delivery dependencies a recovered outcome now needs - see this function's own comment on why a recovered outcome must still be handed to `resolveOutcome`, not advanced directly. */
  readonly deliver: Deliver;
  readonly ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>;
  readonly ppaBreaker: PpaCircuitBreaker;
}

/**
 * The parked-event path for the PII secret - once the blocking retry burst
 * exhausts, this pauses the partition and keeps retrying on a detached timer
 * until the secret recovers.
 *
 * **Deliberately detached from the `eachMessage` call that reached
 * exhaustion.** `createIngestionHandler` calls this and returns without
 * awaiting it - kafkajs won't fetch this partition's next message while it
 * stays paused, and returning early keeps kafkajs's own heartbeat running
 * for as long as the outage lasts, however long that is.
 *
 * **Never relies on Kafka redelivering the parked message.** Once
 * `eachMessage` returns, kafkajs's own fetch position for this partition has
 * already moved past this offset - `pause()`/`resume()` govern *future*
 * fetches, not replay. This function holds the message's own data in
 * closure (via `attempt`) and retries directly against it, calling
 * `kafka.advance` itself once tokenization succeeds.
 *
 * **A recovered outcome is handed to `resolveOutcome`, never advanced
 * directly** - it still owes PPA a delivery. The PII breaker is reset and
 * the partition resumed *before* handing off - closing out the PII-specific
 * park is distinct from whatever `resolveOutcome` does next, which may
 * itself re-pause the partition under `ppaBreaker` if PPA delivery is also
 * still failing; the brief resume-then-repause in that case is a harmless
 * artifact of two independently-owned breakers each closing out their own
 * domain, not a bug.
 *
 * **Owns its own uncaught-exception discipline**, independently of
 * `createIngestionHandler`'s try/catch - this runs later, driven by
 * `setTimeout`, entirely outside that call's stack.
 */
const parkAndReprobe = (params: ParkParams): void => {
  const {
    attempt,
    message,
    at,
    correlationId,
    eventType,
    receivedAt,
    kafka,
    logger,
    metrics,
    alert,
    config,
    breaker,
    deliver,
    ppaRetry,
    ppaBreaker,
  } = params;
  const context: LogContext = { correlationId, eventType, serviceOperation: 'ingestion.pii' };
  const logDeps: LogDeps = { logger, metrics, alert };

  const burstTransition = breaker.recordFailure();
  metrics.setPiiBreakerState(burstTransition.tripped);
  const parkedMessage = `PII secret store still unavailable after retrying at ${at} - parking event, pausing partition ${String(message.partition)} until it recovers`;
  logger.error(parkedMessage, undefined, context);
  alert.raiseRetryExhaustionAlert(parkedMessage, context);
  logTripIfJust(
    burstTransition,
    `Circuit breaker tripped: ${String(burstTransition.consecutiveFailures)} consecutive PII secret failures - consumption paused on the affected partition(s) pending recovery`,
    logDeps,
    context,
  );
  kafka.pause(message.partition);

  const reprobe = async (): Promise<void> => {
    try {
      const outcome = attempt();

      if (!isPiiUnavailable(outcome)) {
        const transition = breaker.recordSuccess();
        metrics.setPiiBreakerState(false);
        if (transition.justRecovered) {
          logger.log(`PII secret store recovered at ${at} - circuit breaker reset`, context);
        }
        // The PII concern is closed; whatever this outcome now is goes
        // through the same classification a fresh record would. Only resume
        // the partition this function itself paused if `resolveOutcome`
        // actually settled the record - a still-transient PPA delivery
        // hands pause/resume ownership to `parkAndReprobePpa` instead.
        const settled = await resolveOutcome(
          outcome,
          { message, at, correlationId, receivedAt },
          { kafka, logger, metrics, alert, deliver, ppaRetry, ppaBreaker },
        );
        if (settled) {
          kafka.resume(message.partition);
        }
        return;
      }

      const failureTransition = breaker.recordFailure();
      metrics.setPiiBreakerState(failureTransition.tripped);
      logTripIfJust(
        failureTransition,
        `Circuit breaker tripped: ${String(failureTransition.consecutiveFailures)} consecutive PII secret failures - consumption paused on the affected partition(s) pending recovery`,
        logDeps,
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

interface PpaParkParams {
  readonly envelope: EventEnvelope;
  /** The retry burst's own final, still-transient result - describing *why* this event is being parked is this function's first log line, not something it has to re-derive. */
  readonly delivery: PpaTransientResult;
  readonly message: ConsumedMessage;
  readonly at: string;
  /** Ack-latency clock start from the original consume - a parked-then-recovered record's latency is still observed, however long the park lasted. */
  readonly receivedAt: number;
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly metrics: Metrics;
  readonly alert: Alert;
  readonly deliver: Deliver;
  readonly reprobeIntervalMs: number;
  readonly breaker: PpaCircuitBreaker;
}

/**
 * The parked-event path for a PPA delivery whose own retry burst exhausted
 * still transient - mirrors `parkAndReprobe` above almost exactly (detached
 * from `eachMessage`, never relies on Kafka redelivery, owns its own
 * uncaught-exception discipline). Differences, both deliberate:
 *
 * - **Retries the envelope directly** (`deliver(envelope)`), not a
 *   recomputed `attempt()` - the envelope is already built.
 * - **A reprobe result is checked with `isPpaTransient`, not a boolean
 *   flip** - it can resolve three ways: a genuine `success`, a
 *   `client-error` surfacing now that PPA is reachable again (logged
 *   exactly as if it had happened on the first attempt), or still
 *   transient. **Both `success` and `client-error` resume the partition and
 *   reset the breaker** - a 4xx is itself proof PPA is responding normally
 *   again, even though this specific envelope is permanently rejected.
 * - **`breaker` is `PpaCircuitBreaker`, scoped per partition** - unlike the
 *   PII secret's single process-wide instance.
 */
const parkAndReprobePpa = (params: PpaParkParams): void => {
  const { envelope, delivery, message, at, receivedAt, kafka, logger, metrics, alert, deliver, reprobeIntervalMs, breaker } = params;
  const { partition } = message;
  // The envelope already carries both fields - nothing to thread through
  // separately the way the PII secret's own `parkAndReprobe` needs to.
  const context: LogContext = {
    correlationId: envelope.correlationId,
    eventType: envelope.eventType,
    serviceOperation: 'ingestion.ppa-delivery',
  };
  const logDeps: LogDeps = { logger, metrics, alert };

  const burstTransition = breaker.recordFailure(partition);
  metrics.setPpaBreakerState(partition, burstTransition.tripped);
  const parkedMessage = `${describePpaFailure(delivery)} at ${at} after retrying - parking event, pausing partition ${String(partition)} until it recovers`;
  logger.error(parkedMessage, undefined, context);
  alert.raiseRetryExhaustionAlert(parkedMessage, context);
  logTripIfJust(
    burstTransition,
    `Circuit breaker tripped for partition ${String(partition)}: ${String(burstTransition.consecutiveFailures)} consecutive PPA delivery failures - consumption paused on this partition pending recovery`,
    logDeps,
    context,
  );
  kafka.pause(partition);

  const resolvePartition = async (result: PpaResolvedResult): Promise<void> => {
    try {
      await kafka.advance(message.partition, message.offset);
    } catch (err) {
      // A broker problem, not a PPA problem - reprobing again on the same
      // timer retries the commit along with everything else.
      logger.error(`Failed to advance offset for a recovered parked event at ${at} - will retry`, err, context);
      setTimeout(() => {
        reprobe();
      }, reprobeIntervalMs);
      return;
    }

    const transition = breaker.recordSuccess(partition);
    metrics.setPpaBreakerState(partition, false);
    if (transition.justRecovered) {
      logger.log(`PPA recovered at ${at} - circuit breaker reset, resuming partition ${String(partition)}`, context);
    }
    if (result.outcome === 'success') {
      metrics.observeAckLatencyMs(Date.now() - receivedAt);
      metrics.incrementForwarded(envelope.eventType);
      logger.log(`Forwarded ${envelope.eventType} (id=${envelope.id}) at ${at}`, context);
    } else {
      logPpaPermanentRejection(result, envelope, at, { logger, metrics, alert });
    }
    kafka.resume(partition);
  };

  const reprobe = async (): Promise<void> => {
    try {
      const result = await deliver(envelope);

      if (!isPpaTransient(result)) {
        await resolvePartition(result);
        return;
      }

      const failureTransition = breaker.recordFailure(partition);
      metrics.setPpaBreakerState(partition, failureTransition.tripped);
      logTripIfJust(
        failureTransition,
        `Circuit breaker tripped for partition ${String(partition)}: ${String(failureTransition.consecutiveFailures)} consecutive PPA delivery failures - consumption paused on this partition pending recovery`,
        logDeps,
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
