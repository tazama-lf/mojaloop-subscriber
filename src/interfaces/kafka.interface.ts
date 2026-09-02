// SPDX-License-Identifier: Apache-2.0

/**
 * The Kafka port (core-knowledge.md §2.1, §3.1; US-MLA-01).
 *
 * Phase 0 covered connection lifecycle only. Phase 2 adds consumption:
 * `subscribe` joins the audit topic under the dedicated consumer group,
 * `run` delivers each record to a handler, and offset control is explicit
 * and three-way - `advance` (commit past a processed record), `pause` /
 * `resume` (per-partition back-pressure) - never delegated to the client
 * library's `autoCommit` (engineering-rules.md N1; plan.md §5).
 *
 * What a record *means* - the `start`/`egress` filter, classification,
 * payload selection - is none of this port's concern. It hands the handler
 * exactly what Kafka gave it and commits exactly what the handler tells it
 * to, nothing more.
 */

/** One consumed record, translated from kafkajs's own message shape. */
export interface ConsumedMessage {
  partition: number;
  /**
   * The record's own offset, exactly as kafkajs reports it - never the
   * offset to commit. `advance` does that arithmetic itself; see its
   * comment below for why callers must not do it themselves.
   */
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

  /** Joins the audit topic under the dedicated consumer group (US-MLA-01 Method step 3; R-18). */
  subscribe: () => Promise<void>;

  /**
   * Starts consumption with `autoCommit: false`. Every record reaches
   * `onMessage` - nothing is skipped, filtered, or classified at this layer;
   * that is `services/` work, US-MLA-01 §3.2 onward.
   *
   * `onMessage` must never let an exception escape. This port makes no
   * retry or skip decision on a handler failure - an uncaught throw here is
   * undefined behaviour (kafkajs's own crash/retry policy), not one of the
   * four classified failure kinds (engineering-rules.md §6.1). Catching and
   * classifying every failure is the handler's job.
   */
  run: (onMessage: MessageHandler) => Promise<void>;

  /**
   * Commits the given record as fully processed. Kafka's commit contract is
   * "the offset of the *next* record to read" - one past what was consumed.
   * This method does that +1 itself, here, once, so no caller has to get an
   * off-by-one right under time pressure and re-process (or skip) a record
   * on the next restart.
   */
  advance: (partition: number, offset: string) => Promise<void>;

  /** Pauses consumption of one partition - the primitive US-MLA-07's circuit breaker uses in Phase 5, not builds here. */
  pause: (partition: number) => void;

  /** Resumes a paused partition, e.g. once a breaker re-probe succeeds. */
  resume: (partition: number) => void;
}
