// SPDX-License-Identifier: Apache-2.0
import type { Alert, AlertSeverity } from '../interfaces/alert.interface';
import type { AlertConfig } from '../interfaces/config.interface';
import type { Logger, LogContext } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';

/** Only `tokenization-failure` fires once per attempt (including every retry) rather than once per record - the other four alert types each describe a distinct, non-repeating fact, so folding them together would lose information instead of just volume. */
const COALESCED_TYPES: ReadonlySet<string> = new Set(['tokenization-failure']);

const DROP_LOG_INTERVAL_MS = 60_000;

interface CoalesceWindow {
  count: number;
  readonly severity: AlertSeverity;
  readonly message: string;
  readonly context: LogContext;
  readonly timer: NodeJS.Timeout;
}

/** Webhook delivery is fire-and-forget and never throws into the caller - an alert about a downstream outage must never itself stall the pipeline. */
export class WebhookAlertClient implements Alert {
  private inFlight = 0;
  private readonly coalesceWindows = new Map<string, CoalesceWindow>();
  private readonly lastDropWarnAt = new Map<string, number>();

  constructor(
    private readonly config: AlertConfig,
    private readonly metrics: Metrics,
    private readonly logger: Logger,
  ) {}

  raiseRejectionAlert(message: string, context: LogContext): void {
    this.raise('rejection', 'failure', message, context);
  }

  raiseRetryExhaustionAlert(message: string, context: LogContext): void {
    this.raise('retry-exhaustion', 'informational', message, context);
  }

  raiseBreakerTripAlert(message: string, context: LogContext): void {
    this.raise('breaker-trip', 'failure', message, context);
  }

  raiseTokenizationFailureAlert(message: string, context: LogContext): void {
    this.raise('tokenization-failure', 'informational', message, context);
  }

  raiseParkStalledAlert(message: string, context: LogContext): void {
    this.raise('park-stalled', 'failure', message, context);
  }

  private raise(type: string, severity: AlertSeverity, message: string, context: LogContext): void {
    this.metrics.incrementAlert(type, severity);

    if (COALESCED_TYPES.has(type)) {
      this.coalesce(type, severity, message, context);
      return;
    }

    this.deliverToWebhook(type, severity, message, context);
  }

  /** Sends the first occurrence of a coalesced type immediately, then folds every further occurrence within `webhookCoalesceMs` into a count - a summary POST fires once at window end rather than one per attempt. */
  private coalesce(type: string, severity: AlertSeverity, message: string, context: LogContext): void {
    const existing = this.coalesceWindows.get(type);
    if (existing !== undefined) {
      existing.count += 1;
      return;
    }

    this.deliverToWebhook(type, severity, message, context);

    const timer = setTimeout(() => {
      this.flushCoalesceWindow(type);
    }, this.config.webhookCoalesceMs);
    timer.unref();
    this.coalesceWindows.set(type, { count: 0, severity, message, context, timer });
  }

  /** Only ever invoked by the timer `coalesce` itself just armed, so the map entry it reads is always the one that scheduled it - never called after `coalesceWindows` has already been cleared for `type` some other way. */
  private flushCoalesceWindow(type: string): void {
    const window = this.coalesceWindows.get(type)!;

    this.coalesceWindows.delete(type);
    if (window.count > 0) {
      const summary = `${window.message} (×${String(window.count + 1)} in the last ${String(this.config.webhookCoalesceMs / 1000)}s)`;
      this.deliverToWebhook(type, window.severity, summary, window.context);
    }
  }

  /** Not `await`ed by any caller - `raise*` runs on the pipeline's hot path, and blocking on an outbound HTTP call would make alerting itself a new failure mode. */
  private deliverToWebhook(type: string, severity: AlertSeverity, message: string, context: LogContext): void {
    const { webhookUrl, webhookTimeoutMs, webhookMaxInFlight } = this.config;
    if (webhookUrl === undefined) return;

    if (this.inFlight >= webhookMaxInFlight) {
      this.dropAlert(type, context);
      return;
    }

    const controller = new AbortController();
    const timer = setTimeout(() => {
      controller.abort();
    }, webhookTimeoutMs);

    const body = JSON.stringify({ type, severity, message, ...context, raisedAt: new Date().toISOString() });

    this.inFlight += 1;
    fetch(webhookUrl, { method: 'POST', headers: { 'content-type': 'application/json' }, body, signal: controller.signal })
      .then((response) => {
        if (!response.ok) {
          this.logger.warn(`Alert webhook responded with HTTP ${String(response.status)} for a ${type} alert`, context);
        }
      })
      .catch((err: unknown) => {
        this.logger.warn(`Alert webhook delivery failed for a ${type} alert: ${err instanceof Error ? err.message : String(err)}`, context);
      })
      .finally(() => {
        clearTimeout(timer);
        this.inFlight -= 1;
      });
  }

  /** The in-flight cap protects this instance's own socket count, not the alert itself - `mla_alerts_total` already recorded it. Logged at most once per type per minute so a burst that fills the cap doesn't also flood the log it's reporting to. */
  private dropAlert(type: string, context: LogContext): void {
    this.metrics.incrementAlertDropped(type);

    const now = Date.now();
    const last = this.lastDropWarnAt.get(type);
    if (last !== undefined && now - last < DROP_LOG_INTERVAL_MS) return;

    this.lastDropWarnAt.set(type, now);
    this.logger.warn(
      `Alert webhook POST dropped for a ${type} alert - in-flight cap (${String(this.config.webhookMaxInFlight)}) reached`,
      context,
    );
  }
}
