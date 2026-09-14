// SPDX-License-Identifier: Apache-2.0
import { CircuitBreaker, type FailureTransition, type SuccessTransition } from './circuit-breaker.service';

export type { FailureTransition, SuccessTransition };

/**
 * The circuit breaker for PPA delivery failures - **one independent
 * `CircuitBreaker` per partition** (see `circuit-breaker.service.ts` for why
 * this scope is right for PPA, unlike the PII secret's single process-wide
 * instance). This class only owns *which* `CircuitBreaker` a partition maps
 * to; the counting itself stays `CircuitBreaker`'s job.
 *
 * Instances are created lazily, once per partition first seen, and never
 * removed - the partition count is small and fixed by the topic's own
 * configuration, so this cannot grow unboundedly.
 *
 * One instance, injected at the composition root, shared across every
 * message the process handles.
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
