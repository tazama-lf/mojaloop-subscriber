// SPDX-License-Identifier: Apache-2.0

/**
 * A consecutive-failure circuit breaker (`plan.md` §7.1 #1 / §8's own
 * "retry exhaustion and circuit breaking are two coordinated mechanisms, not
 * one"). Tracks one thing: a run of consecutive failures against whatever
 * threshold its owner configures it with.
 *
 * **Shared by two failure domains that scope it differently, deliberately
 * left to the caller.** The PII secret (`pii-secret.client.ts`) is a single
 * in-process resource every partition's tokenization reads identically - if
 * it is broken, it is broken for every partition at once, not gradually, so
 * `index.ts` constructs and injects **one process-wide instance** for it. A
 * PPA delivery failure is a per-call HTTP outcome that can genuinely differ
 * partition to partition (one corridor's own envelopes triggering a
 * PPA-side issue that others never see), so `PpaCircuitBreaker`
 * (`ppa-circuit-breaker.service.ts`) instead holds **one instance per
 * partition**, each independently counting only that partition's own
 * consecutive failures - a per-partition counter would be the wrong
 * simplification for the PII case (several partitions independently
 * re-deriving the same "yes, still broken" fact about one shared resource)
 * and a process-wide counter would be the wrong one for PPA (one partition's
 * own localized trouble pausing every other, unrelated corridor). This class
 * itself is neutral to both - it only ever counts what its owner feeds it.
 *
 * **This class does no I/O and holds no reference to a logger.** It is a
 * pure state machine over one integer and one boolean; the caller decides
 * what to log from the transition it returns (engineering-rules.md §3, §5 -
 * an object that only counts is easier to get right, and to test, than one
 * that also decides how to phrase an alert).
 *
 * **Instances are built once and injected, never a module-level singleton**
 * - the same discipline as `keyStore` and `secretStore` (`index.ts`'s own
 * comment). Not per-replica state that needs cross-process coordination
 * (engineering-rules.md §7's "no in-process mutable state that outlives a
 * single request" is about *correctness*-critical state needing
 * coordination across replicas, e.g. idempotency - this is process-local
 * operational bookkeeping about a resource that is itself already
 * process-local and never shared across replicas).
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

export class CircuitBreaker {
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
