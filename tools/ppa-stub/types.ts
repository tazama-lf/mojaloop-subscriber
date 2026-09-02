// SPDX-License-Identifier: Apache-2.0

/**
 * `POST /control {mode, afterN, forMs}` (plan.md §4; environment-simulation.md
 * §3.2). Without this, US-MLA-06/07 are untestable - there is no other way
 * to drive retry-with-backoff, offset-not-advancing, breaker trip, or
 * re-probe/resume.
 */
export type FaultMode = 'ok' | '503' | '500' | '4xx' | 'timeout' | 'flaky';

export interface ControlRequest {
  mode: FaultMode;
  /** Fault engages only once this many requests have already been served `ok`. */
  afterN?: number;
  /** Milliseconds after which the fault auto-reverts to `ok`. */
  forMs?: number;
  /** Status code `4xx` mode returns - defaults to 400. */
  code?: number;
}

export interface ControlStatus {
  mode: FaultMode;
  afterN: number;
  forMs?: number;
  code: number;
  /** Requests served (of any outcome) since the mode was last set. */
  requestCount: number;
  /** Wall-clock ms epoch the fault reverts to `ok`, if `forMs` was given. */
  revertsAt?: number;
}
