// SPDX-License-Identifier: Apache-2.0
import pino, { type Logger as PinoLogger } from 'pino';
import type { Logger } from '../interfaces/logger.interface';

/**
 * The only module in this codebase that imports `pino`.
 *
 * It lives in `clients/` because writing log output is I/O, and because both
 * `services/` and the other adapters need a logger - injecting the port keeps
 * `clients/` from importing `services/` (engineering-rules.md §2.1). The class
 * name matches Tazama's `LoggerService` deliberately: swapping
 * `@tazama-lf/frms-coe-lib` back in is then a change to this file alone
 * (plan.md §3.3).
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

  log(message: string, serviceOperation?: string): void {
    this.logger.info({ serviceOperation }, message);
  }

  warn(message: string, serviceOperation?: string): void {
    this.logger.warn({ serviceOperation }, message);
  }

  debug(message: string, serviceOperation?: string): void {
    this.logger.debug({ serviceOperation }, message);
  }

  error(message: string | Error, error?: unknown, serviceOperation?: string): void {
    const text = message instanceof Error ? message.message : message;
    this.logger.error({ err: error ?? (message instanceof Error ? message : undefined), serviceOperation }, text);
  }
}
