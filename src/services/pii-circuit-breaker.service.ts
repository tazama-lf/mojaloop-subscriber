// SPDX-License-Identifier: Apache-2.0

/**
 * The circuit breaker for PII secret-store failures (`plan.md` §7.1 #1,
 * mirroring the shape US-MLA-07/`plan.md` §8.1 #2 specify for PPA delivery -
 * "retry exhaustion and circuit breaking are two coordinated mechanisms, not
 * one"). Tracks one thing: a **shared, process-wide** run of consecutive
 * failures.
 *
 * **Deliberately process-wide, not per-partition**, unlike the PPA breaker
 * `core-knowledge.md` §3.4/§9 describes. PPA's failure domain is a per-call
 * HTTP dependency that can genuinely behave differently call to call; the
 * PII secret is a single in-process resource (`pii-secret.client.ts`) that
 * every partition's tokenization reads identically - if it is broken, it is
 * broken for every partition at once, not gradually. A per-partition
 * counter would just make several partitions independently re-derive the
 * same "yes, still broken" fact; a single shared counter reflects what is
 * actually failing. `ingestion-consumer.service.ts` still pauses/resumes
 * each partition individually (that is a Kafka primitive, not this class's
 * job) - only the *counting* is shared.
 *
 * **This class does no I/O and holds no reference to a logger.** It is a
 * pure state machine over one integer and one boolean; the caller decides
 * what to log from the transition it returns (engineering-rules.md §3, §5 -
 * an object that only counts is easier to get right, and to test, than one
 * that also decides how to phrase an alert).
 *
 * **One instance, injected at the composition root, shared across every
 * message the process handles** - the same discipline as `keyStore` and
 * `secretStore` (`index.ts`'s own comment). Not per-replica state that needs
 * cross-process coordination (engineering-rules.md §7's "no in-process
 * mutable state that outlives a single request" is about *correctness*-
 * critical state needing coordination across replicas, e.g. idempotency -
 * this is process-local operational bookkeeping about a resource
 * (`pii-secret.client.ts`) that is itself already process-local and never
 * shared across replicas).
 */

export interface FailureTransition {
  readonly consecutiveFailures: number;
  /** True exactly once - the call that pushed `consecutiveFailures` to `threshold` for the first time since the last recovery. */
  readonly justTripped: boolean;
  readonly tripped: boolean;
}

export interface SuccessTransition {
  /** True exactly once - the call that reset the breaker after it had tripped. */
  readonly justRecovered: boolean;
}

export class PiiCircuitBreaker {
  private consecutiveFailures = 0;
  private tripped = false;

  constructor(private readonly threshold: number) {}

  recordFailure(): FailureTransition {
    this.consecutiveFailures += 1;
    const wasTripped = this.tripped;
    if (this.consecutiveFailures >= this.threshold) {
      this.tripped = true;
    }
    return { consecutiveFailures: this.consecutiveFailures, justTripped: this.tripped && !wasTripped, tripped: this.tripped };
  }

  recordSuccess(): SuccessTransition {
    const wasTripped = this.tripped;
    this.consecutiveFailures = 0;
    this.tripped = false;
    return { justRecovered: wasTripped };
  }
}
