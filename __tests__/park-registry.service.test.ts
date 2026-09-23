// SPDX-License-Identifier: Apache-2.0
import { ParkRegistry } from '../src/services/park-registry.service';

/**
 * `ingestion-consumer.service.test.ts` proves this class wired into the real
 * reprobe loops end-to-end; this file is its own unit-level proof of the
 * bookkeeping itself - registration, ticking, hand-off, and the `retrigger`
 * guard against piling a second attempt on top of one still in flight
 * (qa-review-findings.md F-10).
 */
describe('ParkRegistry', () => {
  it('starts with no parks', () => {
    const registry = new ParkRegistry();
    expect(registry.snapshot()).toEqual([]);
  });

  it('register adds a snapshot entry with the given kind, correlationId and reprobeIntervalMs, both timestamps equal at registration', () => {
    const registry = new ParkRegistry();
    const now = Date.now();

    registry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });

    const [entry] = registry.snapshot();
    expect(entry).toMatchObject({ partition: 2, kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20 });
    expect(entry.parkedAt).toBeGreaterThanOrEqual(now);
    expect(entry.lastTickAt).toBe(entry.parkedAt);
  });

  it('tickStart advances lastTickAt but leaves parkedAt unchanged', () => {
    jest.useFakeTimers();
    const registry = new ParkRegistry();
    registry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });
    const [{ parkedAt }] = registry.snapshot();

    jest.advanceTimersByTime(50);
    registry.tickStart(2);

    const [entry] = registry.snapshot();
    expect(entry.parkedAt).toBe(parkedAt);
    expect(entry.lastTickAt).toBe(parkedAt + 50);
    jest.useRealTimers();
  });

  it('tickStart/tickEnd on an unregistered partition is a no-op, not a throw', () => {
    const registry = new ParkRegistry();
    expect(() => {
      registry.tickStart(9);
      registry.tickEnd(9);
    }).not.toThrow();
  });

  it('deregister removes the entry', () => {
    const registry = new ParkRegistry();
    registry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });

    registry.deregister(2);

    expect(registry.snapshot()).toEqual([]);
  });

  it('deregister on an unregistered partition is a no-op, not a throw', () => {
    const registry = new ParkRegistry();
    expect(() => {
      registry.deregister(9);
    }).not.toThrow();
  });

  it('registering a new kind on an already-parked partition is a hand-off - the old entry is replaced, not duplicated', () => {
    const registry = new ParkRegistry();
    registry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });

    registry.register(2, { kind: 'ppa', correlationId: 'corr-1', reprobeIntervalMs: 30, retrigger: jest.fn() });

    const entries = registry.snapshot();
    expect(entries).toHaveLength(1);
    expect(entries[0]).toMatchObject({ partition: 2, kind: 'ppa', reprobeIntervalMs: 30 });
  });

  it('retrigger invokes the registered callback for a parked, non-ticking partition', () => {
    const registry = new ParkRegistry();
    const retrigger = jest.fn();
    registry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger });

    registry.retrigger(2);

    expect(retrigger).toHaveBeenCalledTimes(1);
  });

  it('retrigger is a no-op for an unregistered partition', () => {
    const registry = new ParkRegistry();
    expect(() => {
      registry.retrigger(9);
    }).not.toThrow();
  });

  it('retrigger does nothing while a tick is in flight - never piles a second attempt on top of one that has not finished (qa-review-findings.md F-10)', () => {
    const registry = new ParkRegistry();
    const retrigger = jest.fn();
    registry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger });

    registry.tickStart(2);
    registry.retrigger(2);
    expect(retrigger).not.toHaveBeenCalled();

    registry.tickEnd(2);
    registry.retrigger(2);
    expect(retrigger).toHaveBeenCalledTimes(1);
  });

  it('snapshot is a read-only copy - mutating the returned array does not affect the registry', () => {
    const registry = new ParkRegistry();
    registry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });

    const first = registry.snapshot();
    first.pop();

    expect(registry.snapshot()).toHaveLength(1);
  });

  it('registerTimer on an unregistered partition is a no-op, not a throw (qa-review-findings.md F-11)', () => {
    const registry = new ParkRegistry();
    expect(() => {
      registry.registerTimer(
        9,
        setTimeout(() => {}, 1000),
      );
    }).not.toThrow();
  });

  it('cancelAll clears every pending timer and empties the registry (qa-review-findings.md F-11)', () => {
    jest.useFakeTimers();
    const registry = new ParkRegistry();
    const reprobeA = jest.fn();
    const reprobeB = jest.fn();
    registry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });
    registry.register(5, { kind: 'ppa', correlationId: 'corr-2', reprobeIntervalMs: 20, retrigger: jest.fn() });
    registry.registerTimer(2, setTimeout(reprobeA, 20));
    registry.registerTimer(5, setTimeout(reprobeB, 20));

    registry.cancelAll();
    jest.advanceTimersByTime(1000);

    expect(reprobeA).not.toHaveBeenCalled();
    expect(reprobeB).not.toHaveBeenCalled();
    expect(registry.snapshot()).toEqual([]);
    expect(jest.getTimerCount()).toBe(0);
    jest.useRealTimers();
  });

  it('cancelAll on an empty registry is a no-op, not a throw (qa-review-findings.md F-11)', () => {
    const registry = new ParkRegistry();
    expect(() => {
      registry.cancelAll();
    }).not.toThrow();
  });

  it('registerTimer tracks only the most recently registered handle for a partition - cancelAll only reaches that one', () => {
    jest.useFakeTimers();
    const registry = new ParkRegistry();
    const stale = jest.fn();
    const current = jest.fn();
    registry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });
    registry.registerTimer(2, setTimeout(stale, 20));
    registry.registerTimer(2, setTimeout(current, 20));

    registry.cancelAll();
    jest.advanceTimersByTime(1000);

    // Real reprobe loops only ever have one timer in flight per partition at a time - a second
    // registerTimer call happens only once the first one has already fired, so this overwrite
    // never occurs on a still-pending timer in practice; this test documents that `cancelAll`
    // is a single-slot cancel, not a history of every timer ever registered for a partition.
    expect(current).not.toHaveBeenCalled();
    jest.useRealTimers();
  });
});
