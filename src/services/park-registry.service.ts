// SPDX-License-Identifier: Apache-2.0

/** Which reprobe loop currently owns a parked partition's pause/resume. */
export type ParkKind = 'pii' | 'ppa';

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
  /** The reprobe loop's own pending `setTimeout`, if one is currently scheduled - `undefined` while a tick is in flight and no next one has been armed yet. Tracked here so `cancelAll` (F-11) can reach every outstanding timer without the reprobe loops threading a handle back out themselves. */
  pendingTimer?: NodeJS.Timeout;
}

/**
 * Process-local bookkeeping of which partitions are parked and when each one's reprobe loop last
 * ticked, so `park-watchdog.service.ts` can tell a live loop apart from a silent one. `register`
 * for a new `kind` on an already-parked partition is a legitimate hand-off, not a bug.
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

  /** Called by a reprobe loop right after scheduling its next `setTimeout` - replaces any previous handle for the partition, never combines with it. No-op on an already-deregistered partition (a race with `deregister` loses harmlessly: the timer fires once more, finds nothing to resolve, and is not re-armed). */
  registerTimer(partition: number, timer: NodeJS.Timeout): void {
    const entry = this.parks.get(partition);
    if (entry !== undefined) entry.pendingTimer = timer;
  }

  /**
   * Cancels every reprobe loop's pending timer and clears the registry (qa-review-findings.md F-11).
   * A parked record's offset is uncommitted by design, so losing its in-flight reprobe loses
   * nothing - the next instance to own the partition redelivers it from the last committed offset.
   */
  cancelAll(): void {
    for (const entry of this.parks.values()) {
      if (entry.pendingTimer !== undefined) clearTimeout(entry.pendingTimer);
    }
    this.parks.clear();
  }
}
