// SPDX-License-Identifier: Apache-2.0

/**
 * Exponential backoff with genuinely random jitter. Its own module rather
 * than inlined into `ingestion-consumer.service.ts` - the ordering-sensitive
 * retry loop there is easier to read and test in isolation from the timing
 * arithmetic.
 *
 * Jitter must be genuinely random, not fixed - fixed jitter causes replicas
 * to synchronize their retry storms. Full jitter is used: the delay for a
 * given attempt is drawn uniformly from `[0, base * 2^(attempt - 1)]`, more
 * aggressive than "exponential plus a little jitter" but still matching an
 * exponential base 1s/2s/4s ceiling.
 */

export interface BackoffConfig {
  readonly baseMs: number;
}

const EXPONENT_BASE = 2;

/**
 * `attempt` is 1-indexed (attempt 1 draws under ceiling `baseMs`, attempt 2
 * under `2 * baseMs`, attempt 3 under `4 * baseMs`).
 *
 * `random` is injectable so the "genuinely random" property can be tested
 * deterministically. Defaults to `Math.random` for production use - never
 * awaited, so this stays a pure function of its inputs plus one injected
 * effect.
 */
export const computeBackoffMs = (attempt: number, config: BackoffConfig, random: () => number = Math.random): number => {
  const ceiling = config.baseMs * EXPONENT_BASE ** (attempt - 1);
  return random() * ceiling;
};
