// SPDX-License-Identifier: Apache-2.0
import { WebhookAlertClient } from '../src/clients/alert.client';
import type { AlertConfig } from '../src/interfaces/config.interface';
import type { LogContext, Logger } from '../src/interfaces/logger.interface';
import type { Metrics } from '../src/interfaces/metrics.interface';

/**
 * Phase 6's fourth checklist item (`plan.md` §9). This file's own job is
 * proving the adapter's two sinks in isolation - `Metrics.incrementAlert`
 * (always active) and the optional `fetch`-based webhook - not that the
 * pipeline calls the right `Alert` method at the right point
 * (`ingestion-consumer.service.test.ts`'s own job, mirroring
 * `metrics.client.test.ts`'s own division of labour for `PromClientMetrics`).
 */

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

const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });

const context: LogContext = { correlationId: 'corr-1', eventType: 'QUOTE', serviceOperation: 'ingestion.jws' };

describe('WebhookAlertClient - the metrics-based sink (always active)', () => {
  it.each([
    ['raiseSecurityAlert', 'signature', 'failure'],
    ['raiseRejectionAlert', 'rejection', 'failure'],
    ['raiseRetryExhaustionAlert', 'retry-exhaustion', 'informational'],
    ['raiseBreakerTripAlert', 'breaker-trip', 'failure'],
    ['raiseTokenizationFailureAlert', 'tokenization-failure', 'informational'],
    ['raiseKeyStoreUnavailableAlert', 'keystore-unavailable', 'informational'],
    ['raiseParkStalledAlert', 'park-stalled', 'failure'],
  ] as const)('%s increments mla_alerts_total{type="%s",severity="%s"} via Metrics.incrementAlert', (method, type, severity) => {
    const metrics = buildMetrics();
    const alert = new WebhookAlertClient({ webhookTimeoutMs: 3000 }, metrics, buildLogger());

    alert[method]('a message', context);

    expect(metrics.incrementAlert).toHaveBeenCalledWith(type, severity);
  });

  it('increments the counter even with no webhook configured - the metrics sink alone is a complete, correct configuration', () => {
    const metrics = buildMetrics();
    const alert = new WebhookAlertClient({ webhookTimeoutMs: 3000 }, metrics, buildLogger());

    alert.raiseSecurityAlert('SECURITY: missing FSPIOP-Signature', context);

    expect(metrics.incrementAlert).toHaveBeenCalledWith('signature', 'failure');
  });
});

describe('WebhookAlertClient - the webhook sink (optional, config-driven)', () => {
  const originalFetch = global.fetch;

  afterEach(() => {
    global.fetch = originalFetch;
  });

  it('never calls fetch when no webhookUrl is configured', () => {
    const fetchSpy = jest.fn();
    global.fetch = fetchSpy as unknown as typeof fetch;
    const alert = new WebhookAlertClient({ webhookTimeoutMs: 3000 }, buildMetrics(), buildLogger());

    alert.raiseSecurityAlert('SECURITY: missing FSPIOP-Signature', context);

    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it('POSTs a JSON payload carrying type, severity, message and context when webhookUrl is configured', async () => {
    const fetchSpy = jest.fn().mockResolvedValue({ ok: true, status: 200 });
    global.fetch = fetchSpy as unknown as typeof fetch;
    const config: AlertConfig = { webhookUrl: 'https://alerts.example/hooks/cch-mla', webhookTimeoutMs: 3000 };
    const alert = new WebhookAlertClient(config, buildMetrics(), buildLogger());

    alert.raiseBreakerTripAlert('Circuit breaker tripped', context);
    // The fetch call itself is fire-and-forget (not awaited by raise*) - flush
    // the microtask queue so the assertion below observes it.
    await Promise.resolve();
    await Promise.resolve();

    expect(fetchSpy).toHaveBeenCalledTimes(1);
    const [url, init] = fetchSpy.mock.calls[0] as [string, RequestInit];
    expect(url).toBe('https://alerts.example/hooks/cch-mla');
    expect(init.method).toBe('POST');
    expect(init.headers).toEqual({ 'content-type': 'application/json' });
    const body = JSON.parse(init.body as string) as Record<string, unknown>;
    expect(body).toMatchObject({ type: 'breaker-trip', severity: 'failure', message: 'Circuit breaker tripped', ...context });
    expect(body.raisedAt).toEqual(expect.any(String));
  });

  it('logs a warn, never throws, when the webhook responds with a non-2xx status', async () => {
    const fetchSpy = jest.fn().mockResolvedValue({ ok: false, status: 500 });
    global.fetch = fetchSpy as unknown as typeof fetch;
    const logger = buildLogger();
    const config: AlertConfig = { webhookUrl: 'https://alerts.example/hooks/cch-mla', webhookTimeoutMs: 3000 };
    const alert = new WebhookAlertClient(config, buildMetrics(), logger);

    expect(() => {
      alert.raiseRejectionAlert('PPA rejected the envelope', context);
    }).not.toThrow();
    await Promise.resolve();
    await Promise.resolve();

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('HTTP 500'), context);
  });

  it('logs a warn carrying the error message, never throws, when the webhook fetch itself rejects (an Error)', async () => {
    const fetchSpy = jest.fn().mockRejectedValue(new Error('connect ECONNREFUSED'));
    global.fetch = fetchSpy as unknown as typeof fetch;
    const logger = buildLogger();
    const config: AlertConfig = { webhookUrl: 'https://alerts.example/hooks/cch-mla', webhookTimeoutMs: 3000 };
    const alert = new WebhookAlertClient(config, buildMetrics(), logger);

    alert.raiseRetryExhaustionAlert('parking event', context);
    await Promise.resolve();
    await Promise.resolve();

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('connect ECONNREFUSED'), context);
  });

  it('aborts the fetch once webhookTimeoutMs elapses, via the AbortController the request itself is bound to', async () => {
    jest.useFakeTimers();
    const abortSpy = jest.spyOn(AbortController.prototype, 'abort');
    // Never resolves within this test's own lifetime - the point is proving
    // the timer aborts a hung request, not observing what an aborted fetch
    // itself then does (that is Node's own `fetch`/`undici` contract, not
    // this codebase's).
    const fetchSpy = jest.fn().mockReturnValue(new Promise(() => {}));
    global.fetch = fetchSpy as unknown as typeof fetch;
    const config: AlertConfig = { webhookUrl: 'https://alerts.example/hooks/cch-mla', webhookTimeoutMs: 3000 };
    const alert = new WebhookAlertClient(config, buildMetrics(), buildLogger());

    alert.raiseSecurityAlert('SECURITY: missing FSPIOP-Signature', context);
    await jest.advanceTimersByTimeAsync(3000);

    expect(abortSpy).toHaveBeenCalledTimes(1);
    const [, init] = fetchSpy.mock.calls[0] as [string, RequestInit];
    expect((init.signal as AbortSignal).aborted).toBe(true);

    abortSpy.mockRestore();
    jest.useRealTimers();
  });

  it('logs a warn carrying a stringified reason when the webhook fetch rejects with a non-Error value', async () => {
    // eslint-disable-next-line prefer-promise-reject-errors -- exercising the non-Error branch of the rejection handler deliberately.
    const fetchSpy = jest.fn().mockRejectedValue('aborted');
    global.fetch = fetchSpy as unknown as typeof fetch;
    const logger = buildLogger();
    const config: AlertConfig = { webhookUrl: 'https://alerts.example/hooks/cch-mla', webhookTimeoutMs: 3000 };
    const alert = new WebhookAlertClient(config, buildMetrics(), logger);

    alert.raiseTokenizationFailureAlert('PII tokenization failed', context);
    await Promise.resolve();
    await Promise.resolve();

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('aborted'), context);
  });
});
