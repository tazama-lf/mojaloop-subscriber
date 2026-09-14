// SPDX-License-Identifier: Apache-2.0

/**
 * A consecutive-failure circuit breaker. Tracks one thing: a run of
 * consecutive failures against whatever threshold its owner configures.
 *
 * **Shared by two failure domains that scope it differently, left to the
 * caller.** The PII secret is a single in-process resource every partition
 * reads identically, so it gets **one process-wide instance**. A PPA
 * delivery failure can genuinely differ partition to partition, so
 * `PpaCircuitBreaker` instead holds **one instance per partition**. This
 * class itself is neutral to both - it only counts what its owner feeds it.
 *
 * Does no I/O and holds no logger - a pure state machine over one integer
 * and one boolean; the caller decides what to log from the transition it
 * returns. Instances are built once and injected, never a module-level
 * singleton.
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
