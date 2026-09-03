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
}
