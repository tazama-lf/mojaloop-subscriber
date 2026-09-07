// SPDX-License-Identifier: Apache-2.0
import { CircuitBreaker, type FailureTransition, type SuccessTransition } from './circuit-breaker.service';

export type { FailureTransition, SuccessTransition };

/**
 * The circuit breaker for PPA delivery failures (`plan.md` §8's own "retry
 * exhaustion and circuit breaking are two coordinated mechanisms" item),
 * **one independent `CircuitBreaker` per partition** - see
 * `circuit-breaker.service.ts`'s own comment for why this scope is right
 * for PPA specifically, unlike the PII secret's single process-wide
 * instance. `ingestion-consumer.service.ts` calls `forPartition(partition)`
 * to get that partition's own counter before recording a failure/success on
 * it directly - this class only owns *which* `CircuitBreaker` a partition
 * maps to, not the counting itself (that stays `CircuitBreaker`'s job,
 * unchanged and shared).
 *
 * **Instances are created lazily, once per partition first seen, and never
 * removed.** The number of partitions on `topic-event-audit` is small and
 * fixed by the topic's own configuration (R-18's own territory) - unlike a
 * per-message or per-key map, this cannot grow unboundedly over the
 * process's lifetime, so no eviction policy is needed.
 *
 * One instance, injected at the composition root, shared across every
 * message the process handles - the same discipline `index.ts`'s own
 * comment already establishes for `keyStore`/`secretStore`/the PII breaker.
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
