// SPDX-License-Identifier: Apache-2.0

/**
 * The logging port. Shaped to Tazama's `LoggerService` surface so
 * `@tazama-lf/frms-coe-lib` can be swapped in as a change to the adapter
 * alone. Services depend on this interface; only the adapter in `clients/`
 * imports `pino`.
 */

/**
 * Structured fields every call site can attach. All three are optional -
 * not every log line has all three to give: a startup/infrastructure line
 * has a `serviceOperation` but genuinely no `correlationId`/`eventType`,
 * since neither exists until a specific record is being processed.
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
