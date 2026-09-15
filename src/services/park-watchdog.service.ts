// SPDX-License-Identifier: Apache-2.0
import type { ParkRegistry } from './park-registry.service';
import type { Alert } from '../interfaces/alert.interface';
import type { Logger, LogContext } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';

const MS_PER_SECOND = 1000;

/**
 * A tick more than this many reprobe intervals late is stalled, not merely
 * slow - the same figure the remediation doc names for both the watchdog's
 * own polling cadence and the per-park staleness threshold
 * (qa-review-findings.md F-10).
 */
export const STALLED_AFTER_INTERVALS = 3;

export interface ParkWatchdogDeps {
  readonly registry: ParkRegistry;
  readonly alert: Alert;
  readonly metrics: Metrics;
  readonly logger: Logger;
}

/**
 * One pass over every currently-parked partition. Exported separately from
 * `startParkWatchdog` so a test can call it directly against fake timers
 * without waiting on a real `setInterval`.
 *
 * **Not the primary fix.** `ingestion-consumer.service.ts`'s reprobe loops
 * now re-arm their own next tick from a `finally` block, which closes the two
 * concrete ways a chain was found to die silently (qa-review-findings.md
 * F-10). This is the backstop `engineering-rules.md` §9 asks for regardless -
 * "is anything stuck?" must be answerable from telemetry, since a paused
 * partition with a live reprobe loop and one with a dead loop look identical
 * on `mla_partition_paused` alone. A tick genuinely running long (a slow
 * downstream response) does not trip this: every reprobe attempt in this
 * codebase is bounded by its own request timeout, so `lastTickAt` keeps
 * advancing roughly every `reprobeIntervalMs` regardless of how slow PPA/PII/
 * the key store are, right up until the request timeout itself is exceeded
 * by more than `STALLED_AFTER_INTERVALS` reprobe intervals.
 */
export const checkParks = (deps: ParkWatchdogDeps): void => {
  const { registry, alert, metrics, logger } = deps;
  const now = Date.now();

  for (const park of registry.snapshot()) {
    metrics.setParkAgeSeconds(park.partition, (now - park.parkedAt) / MS_PER_SECOND);

    const sinceLastTickMs = now - park.lastTickAt;
    const stalledAfterMs = park.reprobeIntervalMs * STALLED_AFTER_INTERVALS;
    if (sinceLastTickMs <= stalledAfterMs) continue;

    const context: LogContext = { correlationId: park.correlationId, serviceOperation: 'ingestion.park-watchdog' };
    const message =
      `Partition ${String(park.partition)}'s ${park.kind} reprobe loop has not ticked in ` +
      `${String(sinceLastTickMs)}ms (expected every ${String(park.reprobeIntervalMs)}ms) - re-arming it`;
    logger.error(message, undefined, context);
    alert.raiseParkStalledAlert(message, context);
    registry.retrigger(park.partition);
  }
};

/** Started once at the composition root; `stop()` is called from `shutdown()` so this instance's own interval does not itself become one more thing left running after `SIGTERM`. */
export const startParkWatchdog = (deps: ParkWatchdogDeps, intervalMs: number): { stop: () => void } => {
  const timer = setInterval(() => {
    checkParks(deps);
  }, intervalMs);
  timer.unref();
  return {
    stop: (): void => {
      clearInterval(timer);
    },
  };
};
