// SPDX-License-Identifier: Apache-2.0

/**
 * Full jitter: delay for a given attempt is drawn uniformly from `[0, base * 2^(attempt - 1)]`.
 * Jitter must be genuinely random, not fixed - fixed jitter causes replicas to synchronize retry storms.
 */

export interface BackoffConfig {
  readonly baseMs: number;
}

const EXPONENT_BASE = 2;

/** `attempt` is 1-indexed (attempt 1 draws under ceiling `baseMs`, attempt 2 under `2 * baseMs`, etc). `random` is injectable for deterministic tests. */
export const computeBackoffMs = (attempt: number, config: BackoffConfig, random: () => number = Math.random): number => {
  const ceiling = config.baseMs * EXPONENT_BASE ** (attempt - 1);
  return random() * ceiling;
};
