// SPDX-License-Identifier: Apache-2.0

/**
 * Shape of one element in a capture file, exactly as Redpanda Console
 * exports it (plan.md §1.1; `DRPP_Kafka_E2E_Pack/README.md`). No fields
 * added, removed or reshaped from what a real consumer would see - that
 * fidelity is the entire point of the harness.
 */
export interface CaptureHeader {
  key: string;
  value: {
    payload: string;
    encoding: string;
  };
}

export interface CaptureRecord {
  partitionID: number;
  offset: number;
  timestamp: number;
  compression: string;
  isTransactional: boolean;
  headers: CaptureHeader[];
  key: {
    payload: string;
    rawPayload: string;
    encoding: string;
  };
  value: {
    payload: Record<string, unknown>;
    rawPayload?: string;
    encoding: string;
  };
}

export type SpeedMode = 'burst' | 'real';

export interface DelayPartitionSpec {
  partition: number;
  delayMs: number;
}

export interface CliOptions {
  files: string[];
  topic: string;
  brokers: string[];
  speedMode: SpeedMode;
  /** Divides the real inter-record gap; 1 for plain `--speed real`. */
  speedMultiplier: number;
  only?: string;
  delayPartition?: DelayPartitionSpec;
  duplicateIndices: number[];
  dropOperations: string[];
  corruptIndices: number[];
  stripSignatureIndices: number[];
  resignIndices: number[];
  tamperBodyIndices: number[];
  loop: boolean;
  /**
   * Target records-per-second (`--tps`). Phase 7's load test (plan.md §10)
   * measures against 25 TPS sustained and 125 TPS peak, neither of which
   * `--speed burst` (as fast as possible) or `--speed real` (the capture's
   * own inter-record gaps, spanning ~58h for the 500-record export) can
   * express. Mutually exclusive with `--speed real`/`Nx`: both set the rate.
   */
  tps?: number;
  /**
   * Suppress the per-record line. At 125 TPS for five minutes that line is
   * ~37,500 writes to stdout, enough to throttle the producer being measured
   * and so distort the very number the run exists to establish. Implied by
   * `--tps`. Optional so existing `CliOptions` literals (e.g.
   * `tools/golden/run-golden.ts`) stay valid; absent reads as "not quiet".
   */
  quiet?: boolean;
}
