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

  /** Shared by `next()` below and `isFaulted()` - a fault set with `forMs` must expire for a health check the same way it expires for a business call, without a health probe itself counting as one of the `afterN` business requests that gate engagement. */
  private refreshAutoRevert(): void {
    if (this.revertsAt !== undefined && Date.now() >= this.revertsAt) {
      this.mode = 'ok';
      this.revertsAt = undefined;
    }
  }

  /**
   * `/health/ready`'s own read (qa-review-findings.md F-05) - a real PPA
   * that is failing its business calls is failing its health check too, so
   * the stub must be too, for the breaker's probe-gated reprobe to have
   * anything real to observe. Deliberately ignores `afterN`: that field
   * exists to let the first N business calls through before a fault
   * engages, a business-request-counting convenience with no health-check
   * analogue - every scenario that drives this stub sets a fault mode
   * directly, with no `afterN`, so this stays exact for all of them.
   */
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
