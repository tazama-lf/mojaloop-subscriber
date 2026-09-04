// SPDX-License-Identifier: Apache-2.0
import { PiiCircuitBreaker } from '../src/services/pii-circuit-breaker.service';

describe('PiiCircuitBreaker - shared, process-wide consecutive-failure state (plan.md §7.1 #1)', () => {
  it('does not trip below the threshold', () => {
    const breaker = new PiiCircuitBreaker(3);

    const first = breaker.recordFailure();
    const second = breaker.recordFailure();

    expect(first).toEqual({ consecutiveFailures: 1, justTripped: false, tripped: false });
    expect(second).toEqual({ consecutiveFailures: 2, justTripped: false, tripped: false });
  });

  it('trips exactly on the threshold - justTripped true only on that one transition', () => {
    const breaker = new PiiCircuitBreaker(2);

    const first = breaker.recordFailure();
    const second = breaker.recordFailure();

    expect(first.tripped).toBe(false);
    expect(second).toEqual({ consecutiveFailures: 2, justTripped: true, tripped: true });
  });

  it('stays tripped on further failures, but never reports justTripped again', () => {
    const breaker = new PiiCircuitBreaker(1);

    breaker.recordFailure(); // trips here
    const second = breaker.recordFailure();
    const third = breaker.recordFailure();

    expect(second).toEqual({ consecutiveFailures: 2, justTripped: false, tripped: true });
    expect(third).toEqual({ consecutiveFailures: 3, justTripped: false, tripped: true });
  });

  it('a single threshold of 1 trips on the very first failure', () => {
    const breaker = new PiiCircuitBreaker(1);

    expect(breaker.recordFailure()).toEqual({ consecutiveFailures: 1, justTripped: true, tripped: true });
  });

  it('recordSuccess resets the counter and reports justRecovered only when it had actually tripped', () => {
    const breaker = new PiiCircuitBreaker(2);

    expect(breaker.recordSuccess()).toEqual({ justRecovered: false });

    breaker.recordFailure();
    breaker.recordFailure(); // trips

    expect(breaker.recordSuccess()).toEqual({ justRecovered: true });
  });

  it('a reset breaker requires a full new run of consecutive failures to trip again', () => {
    const breaker = new PiiCircuitBreaker(2);

    breaker.recordFailure();
    breaker.recordFailure(); // trips
    breaker.recordSuccess(); // resets

    const first = breaker.recordFailure();

    expect(first).toEqual({ consecutiveFailures: 1, justTripped: false, tripped: false });
  });

  it('a success partway through a run (never having tripped) resets to zero, not to one below threshold', () => {
    const breaker = new PiiCircuitBreaker(3);

    breaker.recordFailure();
    breaker.recordSuccess();
    const afterReset = breaker.recordFailure();

    expect(afterReset).toEqual({ consecutiveFailures: 1, justTripped: false, tripped: false });
  });
});
