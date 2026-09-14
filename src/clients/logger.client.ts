// SPDX-License-Identifier: Apache-2.0
import pino, { type Logger as PinoLogger } from 'pino';
import type { Logger, LogContext } from '../interfaces/logger.interface';

/**
 * The only module in this codebase that imports `pino`.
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
