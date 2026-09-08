// SPDX-License-Identifier: Apache-2.0

/**
 * The logging port.
 *
 * Shaped to Tazama's `LoggerService` surface so `@tazama-lf/frms-coe-lib` can
 * be swapped in as a change to the adapter alone (plan.md §3.3). Services
 * depend on this interface; only the adapter in `clients/` imports `pino`.
 */

/**
 * Structured fields every call site can attach, per Phase 6's own
 * requirement (`plan.md` §9, `engineering-rules.md` §9): "every line carries
 * `correlationId`, `eventType`, and the pipeline step." All three are
 * optional at the type level because not every log line has all three to
 * give - a startup-time or infrastructure-level line (Kafka connect, a
 * public-key-store reload) has a `serviceOperation` but genuinely no
 * `correlationId`/`eventType`, since neither exists until a specific record
 * is being processed. Passing `undefined` for a field that is not
 * applicable is correct; omitting a field that *is* known is the bug this
 * type exists to make visible at compile time rather than by grep.
 */
export interface LogContext {
  readonly correlationId?: string;
  readonly eventType?: string;
  readonly serviceOperation?: string;
}

export interface Logger {
  log: (message: string, context?: LogContext) => void;
  warn: (message: string, context?: LogContext) => void;
  debug: (message: string, context?: LogContext) => void;
  error: (message: string | Error, error?: unknown, context?: LogContext) => void;
}
