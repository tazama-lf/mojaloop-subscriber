// SPDX-License-Identifier: Apache-2.0
import { Kafka, type Admin, type Consumer, type ConsumerConfig } from 'kafkajs';
import type { KafkaConfig } from '../interfaces/config.interface';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../interfaces/kafka.interface';
import type { Logger } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';

/** kafkajs's own convention: commit the offset of the *next* record to read, one past what was consumed. */
const NEXT_OFFSET = 1n;
/** Kafka protocol convention for "this group has no committed offset yet on this partition" (`Admin.fetchOffsets`'s own `offset` field). */
const NO_COMMITTED_OFFSET = '-1';
const NO_LAG = 0;

/**
 * kafkajs types a header value as `Buffer | string | Array<Buffer | string> |
 * undefined`. Every capture replayed through `capture-feeder` writes flat
 * string headers (`tools/capture-feeder/build-message.ts`), so the array case
 * is not something this topic has ever produced - handled defensively by
 * taking the first entry rather than left to throw.
 */
function headerToString(value: Buffer | string | Array<Buffer | string> | undefined): string | undefined {
  if (value === undefined) return undefined;
  const scalar = Array.isArray(value) ? value[0] : value;
  return scalar.toString();
}

/**
 * Kafka consumer: connection lifecycle (Phase 0) plus consumption (Phase 2,
 * US-MLA-01). `autoCommit` is always `false` - offset advancement is this
 * class's `advance` method, called by a handler, never the library's timer
 * (engineering-rules.md N1).
 *
 * **Phase 6 (`plan.md` §9) adds two metrics this class is the sole source of
 * truth for**, both requiring no change to `run`'s own hot path:
 *
 * - **`mla_partition_paused`** - set directly inside `pause`/`resume`
 *   themselves, since this class is where `consumer.pause()`/`resume()`
 *   actually happen; every caller of this port (`ingestion-consumer.service.ts`'s
 *   PII and PPA park paths) gets the gauge update for free rather than
 *   duplicating the bookkeeping at each call site. This codebase's own
 *   reading of US-MON-01's "paused-offset-rate" - see `metrics.client.ts`'s
 *   own comment on why a state gauge, not a literal rate.
 * - **`mla_consumer_lag`** - polled independently on a timer
 *   (`lagPollIntervalMs`), via a second `Admin` connection, comparing the
 *   broker's own high-water mark (`fetchTopicOffsets`) against this
 *   consumer group's own committed offset (`fetchOffsets`) - **the
 *   *committed* offset, not this instance's in-memory fetch position**,
 *   deliberately: N1 means the fetch position can run ahead of what is
 *   durably committed while a record is mid-retry or parked, and lag
 *   against the committed offset is what actually reflects the pipeline's
 *   own durability contract, not merely how far kafkajs has read ahead in
 *   memory. A partition with no committed offset yet (`-1`, a fresh group)
 *   reports zero lag when `fromBeginning` is false - the same starting
 *   point kafkajs itself would actually consume from - or the full
 *   `high - low` backlog when `fromBeginning` is true.
 */
export class KafkaClient implements KafkaConnection {
  private readonly kafka: Kafka;
  private readonly consumer: Consumer;
  private readonly admin: Admin;
  private readonly logger: Logger;
  private readonly metrics: Metrics;
  private readonly topic: string;
  private readonly groupId: string;
  private readonly fromBeginning: boolean;
  private readonly lagPollIntervalMs: number;
  private connected = false;
  private lagPollTimer?: ReturnType<typeof setInterval>;

  constructor(config: KafkaConfig, logger: Logger, metrics: Metrics) {
    this.logger = logger;
    this.metrics = metrics;
    this.topic = config.auditTopic;
    this.groupId = config.groupId;
    this.fromBeginning = config.fromBeginning;
    this.lagPollIntervalMs = config.lagPollIntervalMs;
    this.kafka = new Kafka({
      clientId: config.clientId,
      brokers: config.brokers,
    });
    this.consumer = this.kafka.consumer({
      /**
       * R-18: a dedicated group. A reused DRPP-internal group name can steal
       * partition assignments from a live payment-path handler - the one
       * misconfiguration here capable of affecting live payments. The value is
       * externally configured and issued by CCH (plan.md §13.2). `subscribe`
       * below is where this group first actually joins the topic.
       */
      groupId: config.groupId,
    } satisfies ConsumerConfig);
    // A separate admin connection, deliberately - `fetchOffsets`/`fetchTopicOffsets`
    // are metadata calls, unrelated to the consumer's own fetch/commit path,
    // and polling them on the consumer connection itself would risk
    // interleaving with `eachMessage`'s own traffic for no benefit.
    this.admin = this.kafka.admin();
  }

  async connect(): Promise<void> {
    await this.consumer.connect();
    await this.admin.connect();
    this.connected = true;
    this.logger.log('Kafka consumer connected', { serviceOperation: 'KafkaClient.connect' });
    this.lagPollTimer = setInterval(() => {
      this.pollLag().catch((err: unknown) => {
        // A metrics-polling failure is this gauge's own problem, not a
        // reason to stop consuming - the next tick tries again.
        this.logger.error('Failed to poll consumer lag', err, { serviceOperation: 'KafkaClient.lag' });
      });
    }, this.lagPollIntervalMs);
  }

  async disconnect(): Promise<void> {
    if (this.lagPollTimer !== undefined) {
      clearInterval(this.lagPollTimer);
      this.lagPollTimer = undefined;
    }
    await this.admin.disconnect();
    await this.consumer.disconnect();
    this.connected = false;
    this.logger.log('Kafka consumer disconnected', { serviceOperation: 'KafkaClient.disconnect' });
  }

  isConnected(): boolean {
    return this.connected;
  }

  async subscribe(): Promise<void> {
    /**
     * `fromBeginning` only governs the *first-ever* join of this consumer
     * group - once a committed offset exists for a partition, kafkajs
     * resumes from it regardless of this flag (US-MLA-01 AC: "reads from its
     * last committed offset; it does not reset to the beginning or the end").
     */
    await this.consumer.subscribe({ topic: this.topic, fromBeginning: this.fromBeginning });
    this.logger.log(`Subscribed to ${this.topic}`, { serviceOperation: 'KafkaClient.subscribe' });
  }

  async run(onMessage: MessageHandler): Promise<void> {
    await this.consumer.run({
      autoCommit: false,
      eachMessage: async ({ partition, message }) => {
        const consumed: ConsumedMessage = {
          partition,
          offset: message.offset,
          key: message.key?.toString() ?? null,
          value: message.value?.toString() ?? null,
          headers: Object.fromEntries(Object.entries(message.headers ?? {}).map(([key, value]) => [key, headerToString(value)])),
          timestamp: message.timestamp,
        };
        await onMessage(consumed);
      },
    });
  }

  async advance(partition: number, offset: string): Promise<void> {
    const nextOffset = (BigInt(offset) + NEXT_OFFSET).toString();
    await this.consumer.commitOffsets([{ topic: this.topic, partition, offset: nextOffset }]);
  }

  pause(partition: number): void {
    this.consumer.pause([{ topic: this.topic, partitions: [partition] }]);
    this.metrics.setPartitionPaused(partition, true);
    this.logger.warn(`Paused partition ${String(partition)}`, { serviceOperation: 'KafkaClient.pause' });
  }

  resume(partition: number): void {
    this.consumer.resume([{ topic: this.topic, partitions: [partition] }]);
    this.metrics.setPartitionPaused(partition, false);
    this.logger.log(`Resumed partition ${String(partition)}`, { serviceOperation: 'KafkaClient.resume' });
  }

  /**
   * One poll tick: compares the broker's own high-water mark against this
   * group's committed offset, per partition, and updates `mla_consumer_lag`.
   * Called on a timer (`connect`) and left to throw back to its own caller,
   * which logs and lets the next tick try again rather than retrying here.
   */
  private async pollLag(): Promise<void> {
    const [highWatermarks, committedOffsets] = await Promise.all([
      this.admin.fetchTopicOffsets(this.topic),
      this.admin.fetchOffsets({ groupId: this.groupId, topics: [this.topic] }),
    ]);
    const committedByPartition = new Map(
      (committedOffsets.find((entry) => entry.topic === this.topic)?.partitions ?? []).map((p) => [p.partition, p.offset]),
    );

    for (const { partition, high, low } of highWatermarks) {
      const committed = committedByPartition.get(partition);
      const lag =
        committed === undefined || committed === NO_COMMITTED_OFFSET
          ? this.fromBeginning
            ? Number(BigInt(high) - BigInt(low))
            : NO_LAG
          : Number(BigInt(high) - BigInt(committed));
      this.metrics.setConsumerLag(partition, lag);
    }
  }
}
