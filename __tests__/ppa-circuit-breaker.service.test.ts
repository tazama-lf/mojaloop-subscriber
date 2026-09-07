// SPDX-License-Identifier: Apache-2.0
import { PpaCircuitBreaker } from '../src/services/ppa-circuit-breaker.service';

describe('PpaCircuitBreaker - one independent CircuitBreaker per partition (plan.md §8)', () => {
  it('counts each partition independently - one partition tripping never affects another', () => {
    const breaker = new PpaCircuitBreaker(2);

    const p2First = breaker.recordFailure(2);
    const p2Second = breaker.recordFailure(2);
    const p5First = breaker.recordFailure(5);

    expect(p2First).toEqual({ consecutiveFailures: 1, justTripped: false, tripped: false });
    expect(p2Second).toEqual({ consecutiveFailures: 2, justTripped: true, tripped: true });
    // Partition 5's own count is unaffected by partition 2 having already tripped.
    expect(p5First).toEqual({ consecutiveFailures: 1, justTripped: false, tripped: false });
  });

  it('creates a partition-scoped counter lazily, starting at zero the first time that partition is seen', () => {
    const breaker = new PpaCircuitBreaker(3);

    expect(breaker.recordFailure(7)).toEqual({ consecutiveFailures: 1, justTripped: false, tripped: false });
  });

  it('recordSuccess resets only the given partition, leaving other partitions counting independently', () => {
    const breaker = new PpaCircuitBreaker(2);

    breaker.recordFailure(2);
    breaker.recordFailure(2); // partition 2 trips
    breaker.recordFailure(5); // partition 5: one failure, not tripped

    const p2Recovery = breaker.recordSuccess(2);
    const p5AfterP2Recovery = breaker.recordFailure(5);

    expect(p2Recovery).toEqual({ justRecovered: true });
    // Partition 5 was never touched by partition 2's own recovery - still mid-run at 2, not reset.
    expect(p5AfterP2Recovery).toEqual({ consecutiveFailures: 2, justTripped: true, tripped: true });
  });

  it('recordSuccess on a partition never seen before is a no-op, not an error', () => {
    const breaker = new PpaCircuitBreaker(2);

    expect(breaker.recordSuccess(9)).toEqual({ justRecovered: false });
  });
});
