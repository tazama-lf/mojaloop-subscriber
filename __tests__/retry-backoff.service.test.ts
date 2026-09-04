// SPDX-License-Identifier: Apache-2.0
import { computeBackoffMs } from '../src/services/retry-backoff.service';

describe('computeBackoffMs - exponential ceilings with genuinely random jitter (plan.md §7.1 #1, engineering-rules.md §7)', () => {
  it.each([
    [1, 1000, 1000],
    [2, 1000, 2000],
    [3, 1000, 4000],
    [1, 10, 10],
  ])('draws attempt %i under a ceiling of %i * 2^(attempt-1) = %i for a given base', (attempt, baseMs, ceiling) => {
    const delay = computeBackoffMs(attempt, { baseMs }, () => 1);
    expect(delay).toBeCloseTo(ceiling);
  });

  it('scales the delay linearly with the injected random value, staying within [0, ceiling)', () => {
    expect(computeBackoffMs(2, { baseMs: 1000 }, () => 0)).toBe(0);
    expect(computeBackoffMs(2, { baseMs: 1000 }, () => 0.5)).toBe(1000);
    expect(computeBackoffMs(2, { baseMs: 1000 }, () => 0.999)).toBeCloseTo(1998, 0);
  });

  it('is genuinely random across repeated calls at the same attempt/base - not a fixed value, the exact failure mode jitter exists to prevent (engineering-rules.md §7)', () => {
    const SAMPLES = 20;
    const delays = Array.from({ length: SAMPLES }, () => computeBackoffMs(3, { baseMs: 1000 }));
    const distinctValues = new Set(delays);

    // A fixed/pseudo-fixed jitter would produce one (or very few) distinct
    // values across 20 real `Math.random()` draws; genuine randomness
    // essentially never repeats a float across this many samples.
    expect(distinctValues.size).toBeGreaterThan(1);
    delays.forEach((delay) => {
      expect(delay).toBeGreaterThanOrEqual(0);
      expect(delay).toBeLessThan(4000);
    });
  });

  it('defaults to Math.random when no random function is injected', () => {
    const randomSpy = jest.spyOn(Math, 'random').mockReturnValue(0.25);

    expect(computeBackoffMs(1, { baseMs: 1000 })).toBe(250);

    randomSpy.mockRestore();
  });
});
