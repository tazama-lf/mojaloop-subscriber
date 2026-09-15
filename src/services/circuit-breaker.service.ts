// SPDX-License-Identifier: Apache-2.0

/**
 * A consecutive-failure circuit breaker, neutral to scope - callers choose one process-wide
 * instance (PII secret) or one per partition (`PpaCircuitBreaker`). Pure state machine, no I/O.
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
