// SPDX-License-Identifier: Apache-2.0
import pino, { type Logger as PinoLogger } from 'pino';
import type { Logger, LogContext } from '../interfaces/logger.interface';

/**
 * The only module in this codebase that imports `pino`.
 *
 * It lives in `clients/` because writing log output is I/O, and because both
 * `services/` and the other adapters need a logger - injecting the port keeps
 * `clients/` from importing `services/` (engineering-rules.md §2.1). The class
 * name matches Tazama's `LoggerService` deliberately: swapping
 * `@tazama-lf/frms-coe-lib` back in is then a change to this file alone
 * (plan.md §3.3).
 *
 * **Phase 6 (`plan.md` §9): every call site's `LogContext` is spread onto
 * pino's own merging-object argument verbatim, whichever of
 * `correlationId`/`eventType`/`serviceOperation` it carries** - this is the
 * one place that decision turns into an actual structured field pino
 * indexes, rather than text a caller interpolated into the message.
 */
export class LoggerService implements Logger {
  private readonly logger: PinoLogger;

  constructor(name: string, level: string, pretty: boolean) {
    this.logger = pino({
      name,
      level,
      ...(pretty ? { transport: { target: 'pino-pretty', options: { translateTime: 'SYS:standard' } } } : {}),
    });
  }

  log(message: string, context?: LogContext): void {
    this.logger.info({ ...context }, message);
  }

  warn(message: string, context?: LogContext): void {
    this.logger.warn({ ...context }, message);
  }

  debug(message: string, context?: LogContext): void {
    this.logger.debug({ ...context }, message);
  }

  error(message: string | Error, error?: unknown, context?: LogContext): void {
    const text = message instanceof Error ? message.message : message;
    this.logger.error({ ...context, err: error ?? (message instanceof Error ? message : undefined) }, text);
  }
}
