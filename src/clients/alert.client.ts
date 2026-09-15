// SPDX-License-Identifier: Apache-2.0
import type { Alert, AlertSeverity } from '../interfaces/alert.interface';
import type { AlertConfig } from '../interfaces/config.interface';
import type { Logger, LogContext } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';

/**
 * The only module in this codebase that ever calls `fetch` for an alert
 * webhook 
 *
 * Webhook delivery is fire-and-forget and never throws into the caller.
 * An alert about a downstream outage must never itself become a reason the
 * pipeline stalls 
 */
export class WebhookAlertClient implements Alert {
  constructor(
    private readonly config: AlertConfig,
    private readonly metrics: Metrics,
    private readonly logger: Logger,
  ) {}

  raiseSecurityAlert(message: string, context: LogContext): void {
    this.raise('signature', 'failure', message, context);
  }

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

  raiseKeyStoreUnavailableAlert(message: string, context: LogContext): void {
    this.raise('keystore-unavailable', 'informational', message, context);
  }

  raiseParkStalledAlert(message: string, context: LogContext): void {
    this.raise('park-stalled', 'failure', message, context);
  }

  private raise(type: string, severity: AlertSeverity, message: string, context: LogContext): void {
    this.metrics.incrementAlert(type, severity);
    this.deliverToWebhook(type, severity, message, context);
  }

  /**
   * Not `await`ed by any caller - deliberately. A `raise*` call happens
   * inline on the pipeline's own hot path (a signature check, a breaker
   * transition); blocking it on an outbound HTTP call to a destination this
   * codebase does not control would make the alert mechanism itself a new
   * failure mode. 
   */
  private deliverToWebhook(type: string, severity: AlertSeverity, message: string, context: LogContext): void {
    const { webhookUrl, webhookTimeoutMs } = this.config;
    if (webhookUrl === undefined) return;

    const controller = new AbortController();
    const timer = setTimeout(() => {
      controller.abort();
    }, webhookTimeoutMs);

    const body = JSON.stringify({ type, severity, message, ...context, raisedAt: new Date().toISOString() });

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
      });
  }
}
