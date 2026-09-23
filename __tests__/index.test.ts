// SPDX-License-Identifier: Apache-2.0
import { shutdown, type Service } from '../src/index';
import { ParkRegistry } from '../src/services/park-registry.service';
import type { Logger } from '../src/interfaces/logger.interface';

/**
 * `shutdown` is the composition root's own cleanup path (qa-review-findings.md F-11): it must
 * cancel every outstanding park reprobe timer so none fires against an already-disconnected
 * consumer, and it must propagate a real failure rather than swallow it, so the orchestrator can
 * tell a clean stop from a failed one by exit code. `index.ts`'s auto-run `bootstrap()` call is
 * guarded behind `require.main === module`, so importing this module here does not itself try to
 * connect to a real broker or open a real HTTP listener.
 */
describe('shutdown', () => {
  const buildLogger = (): jest.Mocked<Logger> => ({
    log: jest.fn(),
    warn: jest.fn(),
    debug: jest.fn(),
    error: jest.fn(),
  });

  const buildService = (overrides: Partial<Service> = {}): Service =>
    ({
      logger: buildLogger(),
      parkRegistry: new ParkRegistry(),
      parkWatchdog: { stop: jest.fn() },
      kafka: { disconnect: jest.fn().mockResolvedValue(undefined) },
      server: { close: jest.fn().mockResolvedValue(undefined) },
      ...overrides,
    }) as unknown as Service;

  it('stops the park watchdog, cancels every pending park timer, disconnects Kafka, and closes the server, in that order', async () => {
    const calls: string[] = [];
    const parkRegistry = new ParkRegistry();
    jest.spyOn(parkRegistry, 'cancelAll').mockImplementation(() => {
      calls.push('cancelAll');
    });
    const service = buildService({
      parkRegistry,
      parkWatchdog: {
        stop: jest.fn(() => {
          calls.push('watchdog.stop');
        }),
      },
      kafka: {
        disconnect: jest.fn(async () => {
          calls.push('kafka.disconnect');
        }),
      } as unknown as Service['kafka'],
      server: {
        close: jest.fn(async () => {
          calls.push('server.close');
        }),
      } as unknown as Service['server'],
    });

    await shutdown(service, 'SIGTERM');

    expect(calls).toEqual(['watchdog.stop', 'cancelAll', 'kafka.disconnect', 'server.close']);
  });

  it('cancels every reprobe timer a park registered, so none fires after shutdown has returned', async () => {
    jest.useFakeTimers();
    const parkRegistry = new ParkRegistry();
    const reprobe = jest.fn();
    parkRegistry.register(2, { kind: 'ppa', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });
    parkRegistry.registerTimer(2, setTimeout(reprobe, 20));
    const service = buildService({ parkRegistry });

    await shutdown(service, 'SIGTERM');
    jest.advanceTimersByTime(1000);

    expect(reprobe).not.toHaveBeenCalled();
    expect(jest.getTimerCount()).toBe(0);
    jest.useRealTimers();
  });

  it('runs cleanup even with no kafka connection or park watchdog configured', async () => {
    const service = buildService({ kafka: undefined, parkWatchdog: undefined });

    await expect(shutdown(service, 'SIGTERM')).resolves.toBeUndefined();
    expect(service.server.close as jest.Mock).toHaveBeenCalledTimes(1);
  });

  it('logs and rethrows when kafka.disconnect fails, instead of swallowing the error (qa-review-findings.md F-11)', async () => {
    const failure = new Error('broker unreachable');
    const service = buildService({
      kafka: { disconnect: jest.fn().mockRejectedValue(failure) } as unknown as Service['kafka'],
    });

    await expect(shutdown(service, 'SIGTERM')).rejects.toThrow(failure);
    expect(service.logger.error).toHaveBeenCalledWith('Error during shutdown', failure, { serviceOperation: 'shutdown' });
  });

  it('logs and rethrows when server.close fails', async () => {
    const failure = new Error('listener already closed');
    const service = buildService({
      server: { close: jest.fn().mockRejectedValue(failure) } as unknown as Service['server'],
    });

    await expect(shutdown(service, 'SIGTERM')).rejects.toThrow(failure);
  });

  it('still cancels park timers before a later step throws', async () => {
    jest.useFakeTimers();
    const parkRegistry = new ParkRegistry();
    const reprobe = jest.fn();
    parkRegistry.register(2, { kind: 'pii', correlationId: 'corr-1', reprobeIntervalMs: 20, retrigger: jest.fn() });
    parkRegistry.registerTimer(2, setTimeout(reprobe, 20));
    const service = buildService({
      parkRegistry,
      kafka: { disconnect: jest.fn().mockRejectedValue(new Error('broker down')) } as unknown as Service['kafka'],
    });

    await expect(shutdown(service, 'SIGTERM')).rejects.toThrow('broker down');
    jest.advanceTimersByTime(1000);

    expect(reprobe).not.toHaveBeenCalled();
    jest.useRealTimers();
  });
});
