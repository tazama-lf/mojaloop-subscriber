// SPDX-License-Identifier: Apache-2.0

/** Offset control is explicit and three-way - `advance`, `pause`/`resume` - never delegated to the client library's `autoCommit`. */

/** One consumed record, translated from kafkajs's own message shape. */
export interface ConsumedMessage {
  partition: number;
  /** The record's own offset, exactly as kafkajs reports it - never the offset to commit; `advance` does that arithmetic itself. */
  offset: string;
  key: string | null;
  value: string | null;
  headers: Record<string, string | undefined>;
  timestamp: string;
  /** Runner-scoped, not message-scoped - safe to call from a later async context recovering this same record (a reprobe tick). */
  heartbeat: () => Promise<void>;
}

export type MessageHandler = (message: ConsumedMessage) => Promise<void>;

export interface KafkaConnection {
  connect: () => Promise<void>;
  disconnect: () => Promise<void>;
  isConnected: () => boolean;

  /** False once the consumer crashed without a kafkajs restart, failed at startup, or stayed stopped past the grace window. Drives `/health/live`. */
  isConsumerAlive: () => boolean;

  /** Records that the consumer will not consume again in this process (e.g. connect/subscribe/run failed at startup). */
  markFailed: (reason: string) => void;

  /** Joins the audit topic under the dedicated consumer group. */
  subscribe: () => Promise<void>;

  /** `onMessage` must never let an exception escape - an uncaught throw here is undefined behaviour, not a classified failure. */
  run: (onMessage: MessageHandler) => Promise<void>;

  /** Commits the given record as fully processed - does the "next offset to read" +1 itself, so no caller has to get an off-by-one right. */
  advance: (partition: number, offset: string) => Promise<void>;

  /** Pauses consumption of one partition - the primitive a circuit breaker uses. */
  pause: (partition: number) => void;

  /** Resumes a paused partition, e.g. once a breaker re-probe succeeds. */
  resume: (partition: number) => void;
}
