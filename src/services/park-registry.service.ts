// SPDX-License-Identifier: Apache-2.0

/** Which reprobe loop currently owns a parked partition's pause/resume. */
export type ParkKind = 'jws' | 'pii' | 'ppa';

/** The read-only view `park-watchdog.service.ts` iterates - never the live entry itself, so a `tick*`/`deregister` call from the reprobe loop cannot mutate a snapshot already handed out. */
export interface ParkSnapshot {
  readonly partition: number;
  readonly kind: ParkKind;
  readonly correlationId: string;
  readonly parkedAt: number;
  readonly lastTickAt: number;
  readonly reprobeIntervalMs: number;
}

interface ParkState {
  kind: ParkKind;
  correlationId: string;
  parkedAt: number;
  lastTickAt: number;
  reprobeIntervalMs: number;
  /** True for the duration of one in-flight reprobe attempt - guards `retrigger` against launching a second, concurrent attempt on top of one that simply hasn't finished yet (qa-review-findings.md F-10). */
  ticking: boolean;
  retrigger: () => void;
}

/**
 * Process-local bookkeeping of which partitions are currently parked (offset
 * withheld pending JWS/PII/PPA recovery) and when each one's reprobe loop
 * last actually started a tick - the same category of operational state as
 * the circuit breakers (`circuit-breaker.service.ts`,
 * `ppa-circuit-breaker.service.ts`), not the cross-replica state
 * `engineering-rules.md` §7 forbids.
 *
 * Exists so `park-watchdog.service.ts` can tell a partition with a live
 * reprobe loop apart from one whose loop has gone silent - both look
 * identical on `mla_partition_paused` alone (qa-review-findings.md F-10).
 * One partition is parked by exactly one mechanism at a time (`kafka.pause`
 * itself only has one caller per partition at once), so `register` for a new
 * `kind` on an already-parked partition is a legitimate hand-off - PII/JWS
 * recovering into a still-failing PPA delivery, for instance - not a bug;
 * the old entry is simply replaced.
 *
 * Does no I/O and holds no logger - a pure map, built once at the
 * composition root and injected, never a module-level singleton, the same
 * discipline `circuit-breaker.service.ts` documents for itself.
 */
export class ParkRegistry {
  private readonly parks = new Map<number, ParkState>();

  /** Called once, right where `kafka.pause(partition)` is - `retrigger` is a closure over that same reprobe loop's own entry point, invoked only by the watchdog and only between ticks. Bundled into one object rather than four positional args, matching `TransientParkParams`/`PpaParkParams`'s own style in `ingestion-consumer.service.ts`. */
  register(partition: number, params: { kind: ParkKind; correlationId: string; reprobeIntervalMs: number; retrigger: () => void }): void {
    const now = Date.now();
    this.parks.set(partition, { ...params, parkedAt: now, lastTickAt: now, ticking: false });
  }

  /** Called once at the start of every reprobe attempt - a stalled loop is defined by the *absence* of this call, not by how long one attempt takes. */
  tickStart(partition: number): void {
    const entry = this.parks.get(partition);
    if (entry !== undefined) {
      entry.lastTickAt = Date.now();
      entry.ticking = true;
    }
  }

  /** Called once an attempt has fully settled (its own `finally`), whether or not it re-armed another tick. */
  tickEnd(partition: number): void {
    const entry = this.parks.get(partition);
    if (entry !== undefined) entry.ticking = false;
  }

  /** Called once, right where `kafka.resume(partition)` is - never called on a hand-off to a different `kind`, since that `kind`'s own `register` already replaced this entry. */
  deregister(partition: number): void {
    this.parks.delete(partition);
  }

  snapshot(): ParkSnapshot[] {
    return [...this.parks.entries()].map(([partition, { kind, correlationId, parkedAt, lastTickAt, reprobeIntervalMs }]) => ({
      partition,
      kind,
      correlationId,
      parkedAt,
      lastTickAt,
      reprobeIntervalMs,
    }));
  }

  /** No-op if the partition is no longer parked, or if a tick is already in flight for it - the watchdog's own job is to notice a *missing* tick, never to pile a second attempt on top of a running one. */
  retrigger(partition: number): void {
    const entry = this.parks.get(partition);
    if (entry !== undefined && !entry.ticking) entry.retrigger();
  }
}
