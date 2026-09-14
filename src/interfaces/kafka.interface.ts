// SPDX-License-Identifier: Apache-2.0

/**
 * The Kafka port. `subscribe` joins the audit topic under the dedicated
 * consumer group, `run` delivers each record to a handler, and offset
 * control is explicit and three-way - `advance`, `pause`/`resume` - never
 * delegated to the client library's `autoCommit`.
 *
 * What a record *means* - filtering, classification, payload selection - is
 * none of this port's concern. It hands the handler exactly what Kafka gave
 * it and commits exactly what the handler tells it to.
 */

/** One consumed record, translated from kafkajs's own message shape. */
export interface ConsumedMessage {
  partition: number;
  /** The record's own offset, exactly as kafkajs reports it - never the offset to commit; `advance` does that arithmetic itself. */
  offset: string;
  key: string | null;
  value: string | null;
  headers: Record<string, string | undefined>;
  timestamp: string;
}

export type MessageHandler = (message: ConsumedMessage) => Promise<void>;

export interface KafkaConnection {
  connect: () => Promise<void>;
  disconnect: () => Promise<void>;
  isConnected: () => boolean;

  /** Joins the audit topic under the dedicated consumer group. */
  subscribe: () => Promise<void>;

  /**
   * Starts consumption with `autoCommit: false`. Every record reaches
   * `onMessage` - nothing is skipped, filtered, or classified at this layer.
   *
   * `onMessage` must never let an exception escape - an uncaught throw here
   * is undefined behaviour (kafkajs's own crash/retry policy), not a
   * classified failure. Catching and classifying every failure is the
   * handler's job.
   */
  run: (onMessage: MessageHandler) => Promise<void>;

  /** Commits the given record as fully processed - does the "next offset to read" +1 itself, so no caller has to get an off-by-one right. */
  advance: (partition: number, offset: string) => Promise<void>;

  /** Pauses consumption of one partition - the primitive a circuit breaker uses. */
  pause: (partition: number) => void;

  /** Resumes a paused partition, e.g. once a breaker re-probe succeeds. */
  resume: (partition: number) => void;
}
