// SPDX-License-Identifier: Apache-2.0

/**
 * `no-console` is a repo-wide lint rule (eslint.config.mjs); the app's own
 * `pino` logger lives behind `src/interfaces/logger.interface.ts` and is
 * scoped to the composition-root-injected app, not standalone CLIs. These
 * tools are human-facing scripts, not structured-log-emitting services, so
 * they get their own trivial stdout/stderr wrapper instead of either.
 */
export function print(line: string): void {
  process.stdout.write(`${line}\n`);
}

export function printError(line: string): void {
  process.stderr.write(`${line}\n`);
}
