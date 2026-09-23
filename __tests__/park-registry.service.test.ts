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
});
