// SPDX-License-Identifier: Apache-2.0
import type { ParkRegistry } from './park-registry.service';
import type { Alert } from '../interfaces/alert.interface';
import type { Logger, LogContext } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';

const MS_PER_SECOND = 1000;

/** A tick more than this many reprobe intervals late is stalled, not merely slow. */
export const STALLED_AFTER_INTERVALS = 3;

export interface ParkWatchdogDeps {
  readonly registry: ParkRegistry;
  readonly alert: Alert;
  readonly metrics: Metrics;
  readonly logger: Logger;
}

/**
 * Exported separately from `startParkWatchdog` so a test can call it against fake timers.
 * Backstop only: a live vs. dead reprobe loop look identical on `mla_partition_paused` alone.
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
