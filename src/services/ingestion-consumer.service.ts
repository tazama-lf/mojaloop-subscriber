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
  /** The DFSP public-key store's own retry/breaker config, independent of `piiRetry` even though the shipped defaults mirror it. */
  readonly jwsRetry: Pick<Configuration['jws'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly jwsBreaker: CircuitBreaker;
  /** Testing-only bypass (JWS_VALIDATION_DISABLED), threaded straight to `buildEnvelopeFromKafkaValue`. */
  readonly jwsValidationDisabled: boolean;
  readonly piiRetry: Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'>;
  readonly piiBreaker: CircuitBreaker;
  readonly ppaClient: PpaClient;
  readonly ppaRetry: Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>;
  readonly ppaBreaker: PpaCircuitBreaker;
  /** Process-local bookkeeping of which partitions are parked, so `park-watchdog.service.ts` can tell a live reprobe loop apart from a dead one. */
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
 * Offset is advanced unconditionally except for a still-transient PPA delivery (parked, handed to
 * `parkAndReprobePpa`) or a JWS/PII local-dependency outage (parked, handed to
 * `parkAndReprobeTransient`) - both paths retry in place first, then park rather than discard.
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
      jwsValidationDisabled,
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
        buildEnvelopeFromKafkaValue(message.value, {
          keyStore,
          secretStore,
          correlationId: correlationId!,
          timestamp,
          jwsValidationDisabled,
        });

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
      // Checked in this order because it is the pipeline's own order (verifyJws precedes tokenizeBody).
      const domains: readonly TransientDependencyDomain[] = [jwsDomain, piiDomain];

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
      // Not wrapped with any metric of its own - a probe is a health question, not a delivery attempt.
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
      // onMessage must never let an exception escape; kafkajs's own reconnect logic recovers the broker connection.
      logger.error(`Unhandled failure processing partition ${String(message.partition)} offset ${message.offset}`, err, {
        correlationId,
        serviceOperation: 'ingestion.unhandled',
      });
    }
  };

/**
 * One implementation shared by every caller (fresh record or one recovering from a park), so a
 * recovery can never bypass PPA delivery. Returns `false` when handed off to `ppaBreaker` instead
 * of settled, so a caller resuming a partition it paused knows not to resume on a re-park.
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
      // `parkAndReprobePpa` takes over pause/resume for this partition - the caller must not resume on top of it.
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
 * The PII secret and the DFSP public-key store are the same failure shape - a single local
 * dependency that can be temporarily unavailable independently of the event being processed.
 * Bundled once here rather than duplicating the retry/park machinery a second time.
 */
interface TransientDependencyDomain {
  readonly reason: 'key-source-unavailable' | 'pii-secret-unavailable';
  /** `park-registry.service.ts`'s own label for this domain. */
  readonly kind: Extract<ParkKind, 'jws' | 'pii'>;
  /** For log lines and alert messages - "DFSP public-key store" / "PII secret store". */
  readonly label: string;
  readonly serviceOperation: 'ingestion.jws' | 'ingestion.pii';
  readonly breaker: CircuitBreaker;
  readonly retry: { readonly maxRetries: number; readonly retryBaseMs: number; readonly reprobeIntervalMs: number };
  readonly setBreakerState: (open: boolean) => void;
}

/** Intersecting, not `Extract<SkippedOutcome, {...}>` - `SkippedOutcome` is a single object type, so `Extract` would collapse to `never` here. */
const isDomainUnavailable = <R extends TransientDependencyDomain['reason']>(
  outcome: EnvelopePipelineOutcome,
  reason: R,
): outcome is SkippedOutcome & { reason: R } => outcome.outcome === 'skipped' && outcome.reason === reason;

/**
 * Blocking `eachMessage` for this short a burst is safe - `config.service.ts`'s cross-field
 * invariant refuses to boot a combination where it is not. `heartbeat` is called after every
 * backoff delay so a longer-than-usual burst never risks the broker evicting this consumer.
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
 * Shared by the main handler and every domain's own reprobe, so recovering from one domain's
 * outage can never silently mis-hand a record still stuck on the other's - without this re-check
 * a JWS park recovering into a fresh PII outage would fall through to `resolveOutcome` unchecked.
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

/** 5xx/timeout/TLS-handshake/network-error are retried; `client-error` (4xx) is excluded - retrying a malformed envelope will not fix it. */
export type PpaTransientResult = Exclude<PpaDeliveryResult, { outcome: 'success' } | { outcome: 'client-error' }>;
/** The complement of `PpaTransientResult` - a delivery that is resolved, one way or the other, with nothing left to retry. */
type PpaResolvedResult = Exclude<PpaDeliveryResult, PpaTransientResult>;

const isPpaTransient = (delivery: PpaDeliveryResult): delivery is PpaTransientResult =>
  delivery.outcome !== 'success' && delivery.outcome !== 'client-error';

/**
 * Mirrors `runTransientRetryBurst` above. The loop re-checks `isPpaTransient` every iteration, not
 * just the attempt count, so a `client-error` arriving on a retry stops the burst immediately.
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
 * Never relies on Kafka redelivering the parked message - `pause`/`resume` govern future fetches,
 * not replay, so this holds the message in closure and retries directly against it.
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
        // Only resume the partition this function itself paused if resolveTransient actually settled the record here -
        // a still-transient result hands pause/resume ownership elsewhere instead.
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
      // Must not let the logger's own failure take the re-arm below down with it.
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
 * Mirrors `parkAndReprobeTransient` above, except both `success` and `client-error` resume the
 * partition and reset the breaker - a 4xx proves PPA is responding normally again.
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
  // Tracked locally since `breaker` has no read-only query, only transitions.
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
      // Once tripped, only a successful probe earns a real delivery attempt.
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
      // Must not let the logger's own failure take the re-arm below down with it.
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
