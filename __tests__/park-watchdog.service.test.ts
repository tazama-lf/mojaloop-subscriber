// SPDX-License-Identifier: Apache-2.0
import { ParkRegistry } from '../src/services/park-registry.service';
import { checkParks, startParkWatchdog, STALLED_AFTER_INTERVALS } from '../src/services/park-watchdog.service';
import type { Alert } from '../src/interfaces/alert.interface';
import type { Logger } from '../src/interfaces/logger.interface';
import type { Metrics } from '../src/interfaces/metrics.interface';

const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });
const buildAlert = (): jest.Mocked<Alert> => ({
  raiseSecurityAlert: jest.fn(),
  raiseRejectionAlert: jest.fn(),
  raiseRetryExhaustionAlert: jest.fn(),
  raiseBreakerTripAlert: jest.fn(),
  raiseTokenizationFailureAlert: jest.fn(),
  raiseKeyStoreUnavailableAlert: jest.fn(),
  raiseParkStalledAlert: jest.fn(),
});
const buildMetrics = (): jest.Mocked<Metrics> => ({
  incrementSkip: jest.fn(),
  incrementRejection: jest.fn(),
  incrementTokenizationFailure: jest.fn(),
  incrementKeyStoreUnavailable: jest.fn(),
  incrementForwarded: jest.fn(),
  incrementDeliveryOutcome: jest.fn(),
  setPiiBreakerState: jest.fn(),
  setJwsBreakerState: jest.fn(),
  setJwsValidationBypassed: jest.fn(),
  setPpaMtlsBypassed: jest.fn(),
  setPpaBreakerState: jest.fn(),
  setPartitionPaused: jest.fn(),
  setParkAgeSeconds: jest.fn(),
  clearParkAgeSeconds: jest.fn(),
  setConsumerLag: jest.fn(),
  observeAckLatencyMs: jest.fn(),
  incrementAlert: jest.fn(),
  render: jest.fn(),
});

describe('checkParks (qa-review-findings.md F-10)', () => {
  beforeEach(() => {
    jest.useFakeTimers();
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it('does nothing when nothing is parked', () => {
    const registry = new ParkRegistry();
    const alert = buildAlert();
    const metrics = buildMetrics();

    checkParks({ registry, alert, metrics, logger: buildLogger() });

    expect(alert.raiseParkStalledAlert).not.toHaveBeenCalled();
    expect(metrics.setParkAgeSeconds).not.toHaveBeenCalled();
  });

  it('records a growing park age and raises no alert for a park whose tick is recent', () => {
    const registry = new ParkRegistry();
    registry.register(2, { kind: 'jws', correlationId: 'corr-1', reprobeIntervalMs: 20_000, retrigger: jest.fn() });
    jest.advanceTimersByTime(5000);
    const alert = buildAlert();
    const metrics = buildMetrics();

    checkParks({ registry, alert, metrics, logger: buildLogger() });

    expect(metrics.setParkAgeSeconds).toHaveBeenCalledWith(2, 5);
    expect(alert.raiseParkStalledAlert).not.toHaveBeenCalled();
  });

  it(`raises raiseParkStalledAlert and calls the retrigger callback once a tick is more than ${String(STALLED_AFTER_INTERVALS)}x reprobeIntervalMs late`, () => {
    const registry = new ParkRegistry();
    const retrigger = jest.fn();
    registry.register(2, { kind: 'ppa', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger });
    jest.advanceTimersByTime(20 * STALLED_AFTER_INTERVALS + 1);
    const alert = buildAlert();
    const metrics = buildMetrics();
    const logger = buildLogger();

    checkParks({ registry, alert, metrics, logger });

    expect(alert.raiseParkStalledAlert).toHaveBeenCalledWith(
      expect.stringContaining("Partition 2's ppa reprobe loop"),
      expect.objectContaining({ correlationId: 'corr-1', serviceOperation: 'ingestion.park-watchdog' }),
    );
    expect(logger.error).toHaveBeenCalled();
    expect(retrigger).toHaveBeenCalledTimes(1);
  });

  it('does not raise while exactly at the threshold - only once it is exceeded', () => {
    const registry = new ParkRegistry();
    registry.register(2, { kind: 'jws', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });
    jest.advanceTimersByTime(20 * STALLED_AFTER_INTERVALS);
    const alert = buildAlert();

    checkParks({ registry, alert, metrics: buildMetrics(), logger: buildLogger() });

    expect(alert.raiseParkStalledAlert).not.toHaveBeenCalled();
  });

  it('does not retrigger a park whose tick is genuinely still in flight, even if stale - ParkRegistry.retrigger is the guard, checkParks just calls it unconditionally', () => {
    const registry = new ParkRegistry();
    const retrigger = jest.fn();
    registry.register(2, { kind: 'ppa', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger });
    registry.tickStart(2);
    jest.advanceTimersByTime(20 * STALLED_AFTER_INTERVALS + 1);
    const alert = buildAlert();

    checkParks({ registry, alert, metrics: buildMetrics(), logger: buildLogger() });

    expect(alert.raiseParkStalledAlert).toHaveBeenCalledTimes(1);
    expect(retrigger).not.toHaveBeenCalled();
  });

  it('checks every parked partition independently', () => {
    const registry = new ParkRegistry();
    registry.register(2, { kind: 'jws', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });
    registry.register(5, { kind: 'ppa', correlationId: 'corr-2', reprobeIntervalMs: 20, retrigger: jest.fn() });
    jest.advanceTimersByTime(20 * STALLED_AFTER_INTERVALS + 1);
    const alert = buildAlert();
    const metrics = buildMetrics();

    checkParks({ registry, alert, metrics, logger: buildLogger() });

    expect(alert.raiseParkStalledAlert).toHaveBeenCalledTimes(2);
    expect(metrics.setParkAgeSeconds).toHaveBeenCalledWith(2, expect.any(Number));
    expect(metrics.setParkAgeSeconds).toHaveBeenCalledWith(5, expect.any(Number));
  });
});

describe('startParkWatchdog', () => {
  beforeEach(() => {
    jest.useFakeTimers();
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it('runs checkParks on the given interval until stopped', () => {
    const registry = new ParkRegistry();
    registry.register(2, { kind: 'jws', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });
    const alert = buildAlert();
    const watchdog = startParkWatchdog({ registry, alert, metrics: buildMetrics(), logger: buildLogger() }, 100);

    jest.advanceTimersByTime(100 * STALLED_AFTER_INTERVALS + 1);
    expect(alert.raiseParkStalledAlert).toHaveBeenCalled();

    watchdog.stop();
    alert.raiseParkStalledAlert.mockClear();
    jest.advanceTimersByTime(10_000);
    expect(alert.raiseParkStalledAlert).not.toHaveBeenCalled();
  });

  it("unref's its own timer so it never keeps the process alive on its own", () => {
    const registry = new ParkRegistry();
    const unref = jest.fn();
    const setIntervalSpy = jest.spyOn(global, 'setInterval').mockReturnValue({ unref } as unknown as ReturnType<typeof setInterval>);

    startParkWatchdog({ registry, alert: buildAlert(), metrics: buildMetrics(), logger: buildLogger() }, 100);

    expect(unref).toHaveBeenCalledTimes(1);
    setIntervalSpy.mockRestore();
  });
});
