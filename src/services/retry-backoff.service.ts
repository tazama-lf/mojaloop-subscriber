// SPDX-License-Identifier: Apache-2.0

/**
 * Exponential backoff with genuinely random jitter (`plan.md` §7.1 #1,
 * mirroring the shape `plan.md` §8.1 #2 recommends for PPA delivery).
 * Deliberately its own module rather than inlined into
 * `ingestion-consumer.service.ts` - the ordering-sensitive retry loop there
 * is easier to read and to test in isolation from the timing arithmetic
 * itself (engineering-rules.md §3, §5).
 *
 * `engineering-rules.md` §7: "Jitter must be genuinely random, not fixed -
 * fixed jitter causes replicas to synchronize their retry storms." Full
 * jitter (Marconi/AWS's own recommended shape) is used rather than a ±% band
 * around the exponential value: the delay for a given attempt is a value
 * drawn uniformly from `[0, base * 2^(attempt - 1)]`, not the exponential
 * value plus a smaller jitter term. This is deliberately more aggressive
 * than "exponential plus a little jitter" - it is the specific shape the
 * retry-storm literature recommends, and it still satisfies the story's
 * "exponential backoff (base 1s/2s/4s) plus random jitter" wording, since
 * the *ceiling* each attempt draws under is exactly 1s/2s/4s.
 */

export interface BackoffConfig {
  readonly baseMs: number;
}

const EXPONENT_BASE = 2;

/**
 * `attempt` is 1-indexed (the first retry is attempt 1, drawing under a
 * ceiling of `baseMs`; the second is attempt 2, ceiling `2 * baseMs`; the
 * third is attempt 3, ceiling `4 * baseMs` - the story's own "1s/2s/4s").
 *
 * `random` is injectable so the "genuinely random" property itself can be
 * tested deterministically (a fixed sequence of `random()` return values
 * produces predictable, checkable delays) without either mocking the global
 * `Math.random` or asserting on real randomness directly. Defaults to
 * `Math.random` for production use - never awaited or otherwise treated as
 * I/O, so this stays a pure function of its inputs plus one injected effect,
 * the same shape `tokenization.service.ts`'s own HMAC call takes.
 */
export const computeBackoffMs = (attempt: number, config: BackoffConfig, random: () => number = Math.random): number => {
  const ceiling = config.baseMs * EXPONENT_BASE ** (attempt - 1);
  return random() * ceiling;
};
