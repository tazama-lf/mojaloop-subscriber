// SPDX-License-Identifier: Apache-2.0
import type { Alert, AlertSeverity } from '../interfaces/alert.interface';
import type { AlertConfig } from '../interfaces/config.interface';
import type { Logger, LogContext } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';

/**
 * The only module in this codebase that ever calls `fetch` for an alert
 * webhook - the same one-adapter-per-external-dependency discipline
 * `logger.client.ts` applies to `pino` and `metrics.client.ts` applies to
 * `prom-client`.
 *
 * **Two sinks, both real, neither a guess at R-37's still-open answer**
 * (`plan.md` §9's own Blocked note):
 *
 * - **The metrics-based sink, always active.** Every `raise*` call
 *   increments `mla_alerts_total{type,severity}` (`Metrics.incrementAlert`)
 *   before anything else - this alone is a complete alert path for a
 *   Prometheus/Alertmanager stack (IDD §10, CCH-owned): an alert *rule*
 *   evaluated against this counter (e.g. `increase(mla_alerts_total{type="signature"}[5m]) > 0`)
 *   is the standard way Prometheus alerting works, and needs no destination
 *   decided in this codebase to exist. Grouping/deduplication of a
 *   frequently-firing condition (a sustained PII outage, say) is
 *   Alertmanager's own job once wired, not something duplicated here.
 * - **The webhook sink, active only when `config.webhookUrl` is set.** A
 *   second, optional, direct-notification path for a concrete destination
 *   decided ahead of Alertmanager rules being authored - genuinely
 *   configurable (N6), not hardcoded to any one destination.
 *
 * **Webhook delivery is fire-and-forget and never throws into the caller.**
 * An alert about a downstream outage must never itself become a reason the
 * pipeline stalls - the same posture `fastify.client.ts`'s own `/metrics`
 * route takes toward a rendering failure. A delivery failure is logged at
 * `warn`, once, and dropped; it is not retried, queued, or fed back into
 * the alert it was reporting.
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

  private raise(type: string, severity: AlertSeverity, message: string, context: LogContext): void {
    this.metrics.incrementAlert(type, severity);
    this.deliverToWebhook(type, severity, message, context);
  }

  /**
   * Not `await`ed by any caller - deliberately. A `raise*` call happens
   * inline on the pipeline's own hot path (a signature check, a breaker
   * transition); blocking it on an outbound HTTP call to a destination this
   * codebase does not control would make the alert mechanism itself a new
   * failure mode. `AbortController` bounds how long the fetch is allowed to
   * hang; `.catch` is what stops a rejected promise from becoming an
   * `unhandledRejection` (`index.ts`'s own process-level handler for that
   * exists for a different class of bug, not this expected case).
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
