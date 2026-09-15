// SPDX-License-Identifier: Apache-2.0

/** Shaped to Tazama's `LoggerService` surface so `@tazama-lf/frms-coe-lib` can be swapped in as a change to the adapter alone. */

/** All three fields are optional - a startup/infrastructure line has a `serviceOperation` but genuinely no `correlationId`/`eventType`. */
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
