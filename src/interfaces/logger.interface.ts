// SPDX-License-Identifier: Apache-2.0

/**
 * The logging port.
 *
 * Shaped to Tazama's `LoggerService` surface so `@tazama-lf/frms-coe-lib` can
 * be swapped in as a change to the adapter alone (plan.md §3.3). Services
 * depend on this interface; only the adapter in `clients/` imports `pino`.
 */
export interface Logger {
  log: (message: string, serviceOperation?: string) => void;
  warn: (message: string, serviceOperation?: string) => void;
  debug: (message: string, serviceOperation?: string) => void;
  error: (message: string | Error, error?: unknown, serviceOperation?: string) => void;
}
