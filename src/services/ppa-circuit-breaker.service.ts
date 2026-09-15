// SPDX-License-Identifier: Apache-2.0
import { CircuitBreaker, type FailureTransition, type SuccessTransition } from './circuit-breaker.service';

export type { FailureTransition, SuccessTransition };

/**
 * One independent `CircuitBreaker` per partition, created lazily and never removed - the
 * partition count is small and fixed by the topic's configuration, so this cannot grow unboundedly.
 */
export class PpaCircuitBreaker {
  private readonly breakers = new Map<number, CircuitBreaker>();

  constructor(private readonly threshold: number) {}

  private forPartition(partition: number): CircuitBreaker {
    let breaker = this.breakers.get(partition);
    if (breaker === undefined) {
      breaker = new CircuitBreaker(this.threshold);
      this.breakers.set(partition, breaker);
    }
    return breaker;
  }

  recordFailure(partition: number): FailureTransition {
    return this.forPartition(partition).recordFailure();
  }

  recordSuccess(partition: number): SuccessTransition {
    return this.forPartition(partition).recordSuccess();
  }
}
