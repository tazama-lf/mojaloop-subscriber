// SPDX-License-Identifier: Apache-2.0
import type { ControlRequest, ControlStatus, FaultMode } from './types';

const DEFAULT_4XX_CODE = 400;

/**
 * In-process fault-injection state. `ppa-stub` is deliberately a single
 * instance (a test double, never a re-implementation -
 * environment-simulation.md §3.2), so module-level mutable state here is not
 * the anti-pattern engineering-rules.md §7 bans in the real MLA/PPA - there
 * is no second replica for it to disagree with.
 */
class ControlState {
  private mode: FaultMode = 'ok';
  private afterN = 0;
  private forMs?: number;
  private code = DEFAULT_4XX_CODE;
  private requestCount = 0;
  private revertsAt?: number;

  set(request: ControlRequest): void {
    this.mode = request.mode;
    this.afterN = request.afterN ?? 0;
    this.forMs = request.forMs;
    this.code = request.code ?? DEFAULT_4XX_CODE;
    this.requestCount = 0;
    this.revertsAt = request.forMs !== undefined ? Date.now() + request.forMs : undefined;
  }

  /** Shared by `next()` and `isFaulted()` so a fault with `forMs` expires the same way for both. */
  private refreshAutoRevert(): void {
    if (this.revertsAt !== undefined && Date.now() >= this.revertsAt) {
      this.mode = 'ok';
      this.revertsAt = undefined;
    }
  }

  /** Mirrors `next()`'s fault state for `/health/ready`, but ignores `afterN` - a probe isn't a business request. */
  isFaulted(): boolean {
    this.refreshAutoRevert();
    return this.mode !== 'ok';
  }

  status(): ControlStatus {
    return {
      mode: this.mode,
      afterN: this.afterN,
      forMs: this.forMs,
      code: this.code,
      requestCount: this.requestCount,
      revertsAt: this.revertsAt,
    };
  }

  /** Called once per business-endpoint request; returns the fault to apply, or `undefined` for a clean pass-through. */
  next(): { mode: FaultMode; code: number } | undefined {
    this.refreshAutoRevert();
    this.requestCount += 1;
    if (this.mode === 'ok') return undefined;
    if (this.requestCount <= this.afterN) return undefined;

    if (this.mode === 'flaky') {
      return Math.random() < 0.5 ? { mode: '500', code: 500 } : undefined;
    }
    return { mode: this.mode, code: this.code };
  }
}

export const controlState = new ControlState();
