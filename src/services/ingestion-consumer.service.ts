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
import type { ParkKind, ParkRegistry } from './park-registry.service';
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
  /** qa-review-findings.md F-01: the DFSP public-key store's own retry/breaker config, independent of `piiRetry` below even though the shipped defaults mirror it. */
  readonly jwsRetry: Pick<Configuration['jws'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly jwsBreaker: CircuitBreaker;
  readonly piiRetry: Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly piiBreaker: CircuitBreaker;
  readonly ppaClient: PpaClient;
  readonly ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>;
  readonly ppaBreaker: PpaCircuitBreaker;
  /** qa-review-findings.md F-10: process-local bookkeeping of which partitions are parked, so `park-watchdog.service.ts` can tell a live reprobe loop apart from a dead one. One instance, built once at the composition root, shared across every message the process handles - the same discipline as `jwsBreaker`/`piiBreaker`/`ppaBreaker` above. */
  readonly parkRegistry: ParkRegistry;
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
 * one place this classification happens, shared by every fresh record and
 * every record recovering from a park:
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
 * **The PII secret and the DFSP public-key store are the pipeline's other
 * two transient exceptions, ahead of `forwarded` ever being reached**
 * (qa-review-findings.md F-01) - each is a single local dependency this
 * replica reads, independently of the event being processed, so an outage of
 * either is retried, parked, and fed its own breaker rather than discarding
 * every event it touches. `resolveTransient` below runs both, in the
 * pipeline's own order (JWS precedes tokenization), and - because a
 * recovering reprobe can surface a *different* domain's fresh outage on the
 * very same record (both secrets can live on the same mounted volume, so a
 * shared underlying outage can clear for one a moment before the other) -
 * it re-checks the outcome against both domains after every burst, never
 * assuming a resolved outcome is automatically ready for `resolveOutcome`.
 * **A record recovering from either park still owes PPA a delivery** -
 * `resolveTransient` hands the recovered outcome to `resolveOutcome` for
 * exactly this reason, the same as a fresh record.
 *
 * Alert paths are wired alongside the `error`/`warn` log line each
 * condition already produces - the log line itself is not the alert; see
 * `clients/alert.client.ts` for what raising an alert actually does.
 */
export const createIngestionHandler =
  (deps: IngestionHandlerDeps): MessageHandler =>
  async (message: ConsumedMessage): Promise<void> => {
    const {
      kafka,
      logger,
      metrics,
      alert,
      keyStore,
      secretStore,
      jwsRetry,
      jwsBreaker,
      piiRetry,
      piiBreaker,
      ppaClient,
      ppaRetry,
      ppaBreaker,
      parkRegistry,
    } = deps;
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
      // can be invoked again later (`runTransientRetryBurst`, `parkAndReprobeTransient`).
      const attempt = (): EnvelopePipelineOutcome =>
        buildEnvelopeFromKafkaValue(message.value, { keyStore, secretStore, correlationId: correlationId!, timestamp });

      const jwsDomain: TransientDependencyDomain = {
        reason: 'key-source-unavailable',
        kind: 'jws',
        label: 'DFSP public-key store',
        serviceOperation: 'ingestion.jws',
        breaker: jwsBreaker,
        retry: jwsRetry,
        setBreakerState: (open) => {
          metrics.setJwsBreakerState(open);
        },
      };
      const piiDomain: TransientDependencyDomain = {
        reason: 'pii-secret-unavailable',
        kind: 'pii',
        label: 'PII secret store',
        serviceOperation: 'ingestion.pii',
        breaker: piiBreaker,
        retry: piiRetry,
        setBreakerState: (open) => {
          metrics.setPiiBreakerState(open);
        },
      };
      // Checked in this order because it is the pipeline's own order
      // (verifyJws precedes tokenizeBody, envelope-pipeline.service.ts) - a
      // record cannot surface a PII problem until its JWS check has already
      // passed, so a fresh attempt is never simultaneously both.
      const domains: readonly TransientDependencyDomain[] = [jwsDomain, piiDomain];

      // Every attempt that comes back unavailable for one of the two
      // domains above counts as one failure for that domain - the initial
      // call, every burst retry, and every reprobe alike, since each is a
      // genuine attempt that hit the same unavailable dependency.
      const attemptAndRecord = (): EnvelopePipelineOutcome => {
        const outcome = attempt();
        if (isDomainUnavailable(outcome, jwsDomain.reason)) {
          metrics.incrementKeyStoreUnavailable();
          alert.raiseKeyStoreUnavailableAlert(`DFSP public-key store unavailable at ${at}`, {
            correlationId: correlationId!,
            eventType: outcome.eventType,
            serviceOperation: jwsDomain.serviceOperation,
          });
        } else if (isDomainUnavailable(outcome, piiDomain.reason)) {
          metrics.incrementTokenizationFailure();
          alert.raiseTokenizationFailureAlert(`PII tokenization failed at ${at}`, {
            correlationId: correlationId!,
            eventType: outcome.eventType,
            serviceOperation: piiDomain.serviceOperation,
          });
        }
        return outcome;
      };
      const deliver: Deliver = async (envelope) => {
        const result = await ppaClient.deliver(envelope);
        metrics.incrementDeliveryOutcome(result.outcome);
        return result;
      };
      // qa-review-findings.md F-05: not wrapped with any metric of its own -
      // a probe is a health question, not a delivery attempt.
      const probeReady = async (): Promise<boolean> => await ppaClient.probeReady();

      const outcome = attemptAndRecord();
      await resolveTransient(outcome, domains, {
        attempt: attemptAndRecord,
        message,
        at,
        correlationId,
        receivedAt,
        kafka,
        logger,
        metrics,
        alert,
        deliver,
        probeReady,
        ppaRetry,
        ppaBreaker,
        parkRegistry,
      });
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
 * exactly one implementation - every caller (a fresh record, or one
 * recovering from a JWS/PII/PPA park) resolves a `forwarded` outcome
 * through this same delivery/retry/park path, so a recovery can never
 * bypass PPA delivery.
 *
 * **Returns whether this record was fully settled here** (`true`: advanced
 * and done) **or handed off elsewhere** (`false`: parked under `ppaBreaker`,
 * which now owns pause/resume for this partition). `resolveTransient`'s own
 * reprobe path uses this to decide whether *it* should resume the partition
 * it paused for a JWS/PII outage - only on a genuine settlement, never when
 * the record immediately re-parks under a still-failing PPA.
 */
const resolveOutcome = async (
  outcome: EnvelopePipelineOutcome,
  context: RecordContext,
  deps: LogDeps & {
    kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
    deliver: Deliver;
    probeReady: () => Promise<boolean>;
    ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>;
    ppaBreaker: PpaCircuitBreaker;
    parkRegistry: ParkRegistry;
  },
): Promise<boolean> => {
  const { message, at, correlationId, receivedAt } = context;
  const { kafka, logger, metrics, alert, deliver, probeReady, ppaRetry, ppaBreaker, parkRegistry } = deps;

  if (outcome.outcome === 'forwarded') {
    // Commit only on PPA HTTP 200: `success` falls through to the normal
    // advance below, `client-error` logs and advances immediately, and a
    // still-transient result after the retry burst parks the event.
    let delivery = await deliver(outcome.envelope);
    if (isPpaTransient(delivery)) {
      delivery = await runPpaRetryBurst(delivery, outcome.envelope, deliver, { ...ppaRetry, heartbeat: message.heartbeat });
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
        probeReady,
        reprobeIntervalMs: ppaRetry.reprobeIntervalMs,
        breaker: ppaBreaker,
        parkRegistry,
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
 * The PII secret and the DFSP public-key store are the same failure shape -
 * a single local dependency this replica reads, which can be temporarily
 * unavailable independently of the event being processed (qa-review-findings.md
 * F-01: a key-store outage was previously treated as a permanent per-event
 * rejection, discarding every event it touched; it is now retried, parked,
 * and fed a breaker exactly like the PII secret always was). Bundled once
 * here rather than duplicating the retry/park machinery a second time.
 */
interface TransientDependencyDomain {
  readonly reason: 'key-source-unavailable' | 'pii-secret-unavailable';
  /** `park-registry.service.ts`'s own label for this domain - qa-review-findings.md F-10. */
  readonly kind: Extract<ParkKind, 'jws' | 'pii'>;
  /** For log lines and alert messages - "DFSP public-key store" / "PII secret store". */
  readonly label: string;
  readonly serviceOperation: 'ingestion.jws' | 'ingestion.pii';
  readonly breaker: CircuitBreaker;
  readonly retry: { readonly maxRetries: number; readonly retryBaseMs: number; readonly reprobeIntervalMs: number };
  readonly setBreakerState: (open: boolean) => void;
}

/**
 * Intersecting, not `Extract<SkippedOutcome, {...}>` - `SkippedOutcome` is a
 * single object type whose `reason` field spans the whole
 * `EnvelopeSkipReason` union, not itself a union of differently-shaped
 * members. `Extract` against a single object type collapses to `never`
 * here; intersecting narrows the `reason` field correctly instead.
 */
const isDomainUnavailable = <R extends TransientDependencyDomain['reason']>(
  outcome: EnvelopePipelineOutcome,
  reason: R,
): outcome is SkippedOutcome & { reason: R } => outcome.outcome === 'skipped' && outcome.reason === reason;

/**
 * The initial, blocking retry sequence for one event, against one domain -
 * up to `domain.retry.maxRetries` further attempts, exponential backoff with
 * genuinely random jitter under 1s/2s/4s ceilings. Blocking `eachMessage`
 * for this short a sequence is safe - kafkajs's own session-timeout default
 * is well above this, and `config.service.ts`'s own cross-field invariant
 * (qa-review-findings.md F-07) refuses to boot a combination where it is not.
 * `heartbeat` is called after every backoff delay so a longer-than-usual
 * burst (a generous `*_MAX_RETRIES`/`*_RETRY_BASE_MS`) never risks the
 * broker evicting this consumer mid-burst on its own, independently of
 * whether the session-timeout margin happens to cover it - kafkajs rate-
 * limits its own `heartbeat()` to `heartbeatInterval` internally, so calling
 * it every iteration costs nothing on the iterations it is a no-op
 * (qa-review-findings.md F-08; `partitionsConsumedConcurrently`, this
 * function's other half, is `KafkaClient`'s own concern, not this handler's).
 * `parkAndReprobeTransient` takes over once this is exhausted, so an outage
 * of *unknown* duration never blocks `eachMessage`.
 */
const runTransientRetryBurst = async (
  initialOutcome: EnvelopePipelineOutcome,
  attempt: () => EnvelopePipelineOutcome,
  domain: TransientDependencyDomain,
  heartbeat: () => Promise<void>,
): Promise<EnvelopePipelineOutcome> => {
  let outcome = initialOutcome;
  for (let attemptNumber = 1; attemptNumber <= domain.retry.maxRetries; attemptNumber += 1) {
    await delay(computeBackoffMs(attemptNumber, { baseMs: domain.retry.retryBaseMs }));
    await heartbeat();
    outcome = attempt();
    if (!isDomainUnavailable(outcome, domain.reason)) {
      domain.breaker.recordSuccess();
      domain.setBreakerState(false);
      return outcome;
    }
  }
  return outcome;
};

interface TransientResolutionContext {
  readonly attempt: () => EnvelopePipelineOutcome;
  readonly message: ConsumedMessage;
  readonly at: string;
  readonly correlationId: string;
  readonly receivedAt: number;
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly metrics: Metrics;
  readonly alert: Alert;
  readonly deliver: Deliver;
  readonly probeReady: () => Promise<boolean>;
  readonly ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>;
  readonly ppaBreaker: PpaCircuitBreaker;
  readonly parkRegistry: ParkRegistry;
}

/**
 * Runs one already-computed outcome through the full transient-dependency
 * classification against every domain named in `domains`, in order: if the
 * outcome is unavailable for a domain, retries that domain's burst and, on
 * continued failure, parks under that domain's own breaker and returns
 * without ever reaching `resolveOutcome`. Otherwise - forwarded, a Phase-2/
 * JWS/envelope permanent rejection, or (after a burst resolves one domain)
 * *another* domain's own unavailable reason - the loop keeps checking the
 * remaining domains against the (possibly now-changed) outcome, and only
 * once none apply does it fall through to `resolveOutcome`.
 *
 * **Shared by the main handler** (a fresh record, called once) **and every
 * domain's own reprobe** (`parkAndReprobeTransient` below, a record
 * recovering from a park) **so recovering from one domain's outage can
 * never silently mis-hand a record still stuck on the other's** - without
 * this re-check, a JWS park recovering into a fresh PII outage on the exact
 * same record would fall straight into `resolveOutcome`/`logEnvelopeSkip`,
 * which has no case for either unavailable reason (both are meant to be
 * structurally unreachable there) and would log a misleading "schema
 * validation failed" message while advancing the offset - the same
 * silent-data-loss shape this whole mechanism exists to prevent.
 */
const resolveTransient = async (
  initialOutcome: EnvelopePipelineOutcome,
  domains: readonly TransientDependencyDomain[],
  ctx: TransientResolutionContext,
): Promise<{ readonly settled: boolean }> => {
  let outcome = initialOutcome;

  for (const domain of domains) {
    if (!isDomainUnavailable(outcome, domain.reason)) continue;

    const afterBurst = await runTransientRetryBurst(outcome, ctx.attempt, domain, ctx.message.heartbeat);
    if (isDomainUnavailable(afterBurst, domain.reason)) {
      parkAndReprobeTransient({
        domain,
        domains,
        attempt: ctx.attempt,
        message: ctx.message,
        at: ctx.at,
        correlationId: ctx.correlationId,
        eventType: afterBurst.eventType,
        receivedAt: ctx.receivedAt,
        kafka: ctx.kafka,
        logger: ctx.logger,
        metrics: ctx.metrics,
        alert: ctx.alert,
        deliver: ctx.deliver,
        probeReady: ctx.probeReady,
        ppaRetry: ctx.ppaRetry,
        ppaBreaker: ctx.ppaBreaker,
        parkRegistry: ctx.parkRegistry,
      });
      return { settled: false };
    }
    outcome = afterBurst;
  }

  const settled = await resolveOutcome(
    outcome,
    { message: ctx.message, at: ctx.at, correlationId: ctx.correlationId, receivedAt: ctx.receivedAt },
    {
      kafka: ctx.kafka,
      logger: ctx.logger,
      metrics: ctx.metrics,
      alert: ctx.alert,
      deliver: ctx.deliver,
      probeReady: ctx.probeReady,
      ppaRetry: ctx.ppaRetry,
      ppaBreaker: ctx.ppaBreaker,
      parkRegistry: ctx.parkRegistry,
    },
  );
  return { settled };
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
 * mirrors `runTransientRetryBurst` above. `parkAndReprobePpa` takes over once
 * this is exhausted and the result is still transient.
 *
 * The loop condition re-checks `isPpaTransient` every iteration, not just
 * the attempt count: a `client-error` arriving on a retry must stop the
 * burst immediately rather than spend remaining attempts retrying a
 * permanent failure.
 *
 * Takes `deliver` (already wrapped to record the delivery-outcome metric),
 * not the raw `PpaClient` - every retry is a real HTTP round trip and counts.
 *
 * `config.heartbeat` is called after every backoff delay, same reasoning and
 * same kafkajs rate-limiting as `runTransientRetryBurst`'s own
 * (qa-review-findings.md F-08) - this burst's own per-attempt `timeoutMs` on
 * top of the backoff delay is exactly the shape that most needs it. Bundled
 * into `config` alongside `maxRetries`/`retryBaseMs`, rather than its own
 * parameter, to stay under the file's own max-params limit.
 */
const runPpaRetryBurst = async (
  initialDelivery: PpaDeliveryResult,
  envelope: EventEnvelope,
  deliver: Deliver,
  config: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs'> & { readonly heartbeat: () => Promise<void> },
): Promise<PpaDeliveryResult> => {
  let delivery = initialDelivery;
  for (let attemptNumber = 1; attemptNumber <= config.maxRetries && isPpaTransient(delivery); attemptNumber += 1) {
    await delay(computeBackoffMs(attemptNumber, { baseMs: config.retryBaseMs }));
    await config.heartbeat();
    delivery = await deliver(envelope);
  }
  return delivery;
};

interface TransientParkParams {
  readonly domain: TransientDependencyDomain;
  /** The full domain list - a recovering reprobe re-checks the outcome against all of them via `resolveTransient`, not just its own, since a different domain's outage can surface on the very same record. */
  readonly domains: readonly TransientDependencyDomain[];
  readonly attempt: () => EnvelopePipelineOutcome;
  readonly message: ConsumedMessage;
  readonly at: string;
  readonly correlationId: string;
  /** `undefined` when classification never resolved one before this domain's check ran - not possible on today's path, kept optional so the type doesn't overstate what every caller can supply. */
  readonly eventType?: string;
  /** Ack-latency clock start, carried through so a recovered-and-delivered record's latency is still observed even though its own "consume" happened long before this reprobe tick. */
  readonly receivedAt: number;
  readonly kafka: Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>;
  readonly logger: Logger;
  readonly metrics: Metrics;
  readonly alert: Alert;
  readonly deliver: Deliver;
  readonly probeReady: () => Promise<boolean>;
  readonly ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>;
  readonly ppaBreaker: PpaCircuitBreaker;
  readonly parkRegistry: ParkRegistry;
}

/**
 * The parked-event path for one transient-dependency domain (JWS or PII) -
 * once the blocking retry burst exhausts, this pauses the partition and
 * keeps retrying on a detached timer until the domain recovers.
 *
 * **Deliberately detached from the `eachMessage` call that reached
 * exhaustion.** `resolveTransient`'s caller returns without awaiting it -
 * kafkajs won't fetch this partition's next message while it stays paused,
 * and returning early keeps kafkajs's own heartbeat running for as long as
 * the outage lasts, however long that is.
 *
 * **Never relies on Kafka redelivering the parked message.** Once
 * `eachMessage` returns, kafkajs's own fetch position for this partition has
 * already moved past this offset - `pause()`/`resume()` govern *future*
 * fetches, not replay. This function holds the message's own data in
 * closure (via `attempt`) and retries directly against it, calling
 * `kafka.advance` itself once the domain recovers.
 *
 * **A recovered outcome is handed to `resolveTransient`, never to
 * `resolveOutcome` directly** - it still owes PPA a delivery, and it may
 * still be unavailable for the *other* domain (`resolveTransient`'s own
 * comment has the full account of why). This domain's own breaker is reset
 * regardless; the partition is resumed only if `resolveTransient` actually
 * settled the record here - a still-transient result (re-parked under the
 * other domain's breaker, or under `ppaBreaker` if PPA delivery is also
 * still failing) hands pause/resume ownership elsewhere instead, and this
 * loop's own park is deregistered (qa-review-findings.md F-10) without ever
 * calling `kafka.resume` itself.
 *
 * **Re-arms its own next tick from a `finally` block, not as the last line
 * of the try** (qa-review-findings.md F-10) - a `logger.error` that itself
 * throws inside the `catch`, or any other exception on a path that used to
 * fall through to the trailing `setTimeout`, no longer skips re-scheduling.
 * `parkRegistry` (`park-registry.service.ts`) is told about every tick this
 * loop actually starts, independently of the `finally`-based re-arm, so
 * `park-watchdog.service.ts` can tell a live loop from a dead one even in a
 * failure mode nobody has thought of yet - belt and braces, not a
 * substitute for the `finally` fix.
 *
 * **Owns its own uncaught-exception discipline**, independently of
 * `createIngestionHandler`'s try/catch - this runs later, driven by
 * `setTimeout`, entirely outside that call's stack.
 */
const parkAndReprobeTransient = (params: TransientParkParams): void => {
  const {
    domain,
    domains,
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
    deliver,
    probeReady,
    ppaRetry,
    ppaBreaker,
    parkRegistry,
  } = params;
  const { partition } = message;
  const context: LogContext = { correlationId, eventType, serviceOperation: domain.serviceOperation };
  const logDeps: LogDeps = { logger, metrics, alert };

  const burstTransition = domain.breaker.recordFailure();
  domain.setBreakerState(burstTransition.tripped);
  const parkedMessage = `${domain.label} still unavailable after retrying at ${at} - parking event, pausing partition ${String(partition)} until it recovers`;
  logger.error(parkedMessage, undefined, context);
  alert.raiseRetryExhaustionAlert(parkedMessage, context);
  logTripIfJust(
    burstTransition,
    `Circuit breaker tripped: ${String(burstTransition.consecutiveFailures)} consecutive ${domain.label} failures - consumption paused on the affected partition(s) pending recovery`,
    logDeps,
    context,
  );
  kafka.pause(partition);

  const reprobe = async (): Promise<void> => {
    let done = false;
    parkRegistry.tickStart(partition);
    try {
      const outcome = attempt();

      if (!isDomainUnavailable(outcome, domain.reason)) {
        const transition = domain.breaker.recordSuccess();
        domain.setBreakerState(false);
        if (transition.justRecovered) {
          logger.log(`${domain.label} recovered at ${at} - circuit breaker reset`, context);
        }
        // This domain's own concern is closed; the (possibly now-different)
        // outcome goes through the same full classification a fresh record
        // would, since it may still owe PPA a delivery or still be stuck on
        // the *other* domain (`resolveTransient`'s own comment). Only resume
        // the partition this function itself paused if that call actually
        // settled the record here - a still-transient result hands
        // pause/resume ownership elsewhere instead (a hand-off already
        // re-registered this partition under its own new `kind`, so this
        // loop must not deregister it out from under the new owner).
        const { settled } = await resolveTransient(outcome, domains, {
          attempt,
          message,
          at,
          correlationId,
          receivedAt,
          kafka,
          logger,
          metrics,
          alert,
          deliver,
          probeReady,
          ppaRetry,
          ppaBreaker,
          parkRegistry,
        });
        if (settled) {
          kafka.resume(partition);
          parkRegistry.deregister(partition);
          metrics.clearParkAgeSeconds(partition);
        }
        done = true;
        return;
      }

      const failureTransition = domain.breaker.recordFailure();
      domain.setBreakerState(failureTransition.tripped);
      logTripIfJust(
        failureTransition,
        `Circuit breaker tripped: ${String(failureTransition.consecutiveFailures)} consecutive ${domain.label} failures - consumption paused on the affected partition(s) pending recovery`,
        logDeps,
        context,
      );
    } catch (err) {
      // The logger is the thing most likely to fail here, and it must not
      // be allowed to take the re-arm below down with it (qa-review-findings.md F-10).
      try {
        logger.error(`Unhandled failure reprobing a parked event at ${at}`, err, context);
      } catch {
        /* nothing left to log with */
      }
    } finally {
      parkRegistry.tickEnd(partition);
      if (!done) {
        setTimeout(() => {
          reprobe();
        }, domain.retry.reprobeIntervalMs);
      }
    }
  };

  parkRegistry.register(partition, {
    kind: domain.kind,
    correlationId,
    reprobeIntervalMs: domain.retry.reprobeIntervalMs,
    retrigger: () => {
      reprobe();
    },
  });

  setTimeout(() => {
    reprobe();
  }, domain.retry.reprobeIntervalMs);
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
  readonly probeReady: () => Promise<boolean>;
  readonly reprobeIntervalMs: number;
  readonly breaker: PpaCircuitBreaker;
  readonly parkRegistry: ParkRegistry;
}

/**
 * The parked-event path for a PPA delivery whose own retry burst exhausted
 * still transient - mirrors `parkAndReprobeTransient` above almost exactly
 * (detached from `eachMessage`, never relies on Kafka redelivery, owns its
 * own uncaught-exception discipline). Differences, both deliberate:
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
 *   PII secret's and DFSP public-key store's own single process-wide
 *   instances.
 * - **Two distinct reprobe behaviours, gated on the breaker's own tripped
 *   state** (qa-review-findings.md F-05, core-knowledge.md §3.5's two
 *   stages). Below threshold, a tick retries the parked event directly, as
 *   above. At/above threshold, a tick **stops attempting the paused event
 *   directly** and probes `/health/ready` instead; only a successful probe
 *   earns that tick a real `deliver(envelope)` call. A failed probe counts
 *   toward the same consecutive-failure count a failed delivery would (it
 *   is equally evidence PPA is still down) but a *successful* probe is not
 *   itself a breaker success - only the delivery that follows is, so
 *   `justRecovered` still fires only on a genuine recovery.
 * - **Re-arms its own next tick from a `finally` block** (qa-review-findings.md
 *   F-10), the same fix and the same reasoning as `parkAndReprobeTransient`'s
 *   own - except where `resolvePartition`'s commit-retry already scheduled
 *   the next tick itself, in which case this loop's `finally` must not
 *   schedule a second one; a `done` flag distinguishes the two.
 */
const parkAndReprobePpa = (params: PpaParkParams): void => {
  const {
    envelope,
    delivery,
    message,
    at,
    receivedAt,
    kafka,
    logger,
    metrics,
    alert,
    deliver,
    probeReady,
    reprobeIntervalMs,
    breaker,
    parkRegistry,
  } = params;
  const { partition } = message;
  // The envelope already carries both fields - nothing to thread through
  // separately the way `parkAndReprobeTransient` needs to.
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
  // The breaker's own tripped state at park time, tracked locally rather than
  // re-derived from `breaker` each tick (it has no read-only query, only
  // transitions) - kept current below by every `recordPpaFailure` call.
  let tripped = burstTransition.tripped;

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
    parkRegistry.deregister(partition);
    metrics.clearParkAgeSeconds(partition);
  };

  /** One consecutive-failure record, shared by a failed probe and a still-transient delivery - both mean the same thing to the breaker. */
  const recordPpaFailure = (): void => {
    const failureTransition = breaker.recordFailure(partition);
    tripped = failureTransition.tripped;
    metrics.setPpaBreakerState(partition, failureTransition.tripped);
    logTripIfJust(
      failureTransition,
      `Circuit breaker tripped for partition ${String(partition)}: ${String(failureTransition.consecutiveFailures)} consecutive PPA delivery failures - consumption paused on this partition pending recovery`,
      logDeps,
      context,
    );
  };

  const reprobe = async (): Promise<void> => {
    let done = false;
    parkRegistry.tickStart(partition);
    try {
      // Stage two once tripped: stop attempting the paused event directly -
      // ask health first, and only spend a real envelope POST on a tick
      // whose probe actually succeeded.
      const canAttemptDelivery = !tripped || (await probeReady());

      if (!canAttemptDelivery) {
        recordPpaFailure();
      } else {
        const result = await deliver(envelope);

        if (!isPpaTransient(result)) {
          // `resolvePartition` schedules its own commit-retry tick on an
          // `advance` failure (its own comment above) - either way, this
          // loop's own re-arm below must not also schedule one.
          await resolvePartition(result);
          done = true;
          return;
        }

        recordPpaFailure();
      }
    } catch (err) {
      // The logger is the thing most likely to fail here, and it must not
      // be allowed to take the re-arm below down with it (qa-review-findings.md F-10).
      try {
        logger.error(`Unhandled failure reprobing a parked event at ${at}`, err, context);
      } catch {
        /* nothing left to log with */
      }
    } finally {
      parkRegistry.tickEnd(partition);
      if (!done) {
        setTimeout(() => {
          reprobe();
        }, reprobeIntervalMs);
      }
    }
  };

  parkRegistry.register(partition, {
    kind: 'ppa',
    correlationId: envelope.correlationId,
    reprobeIntervalMs,
    retrigger: () => {
      reprobe();
    },
  });

  setTimeout(() => {
    reprobe();
  }, reprobeIntervalMs);
};
