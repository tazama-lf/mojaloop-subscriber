// SPDX-License-Identifier: Apache-2.0
import { Kafka, CompressionCodecs, CompressionTypes, type Admin, type Consumer, type ConsumerConfig } from 'kafkajs';
import { codec as lz4Codec } from 'kafka-lz4-lite';
import type { KafkaConfig } from '../interfaces/config.interface';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../interfaces/kafka.interface';
import type { Logger } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';

/**
 * kafkajs ships no compression codecs of its own beyond GZIP - Snappy, LZ4
 * and ZSTD are "pluggable" by design (its own README). `topic-event-audit`
 * producers compress with LZ4 (found running this against a real Mojaloop
 * switch's Kafka broker, not assumed - docs/deployment/local-deployment.md):
 * with no codec registered, every fetch containing an LZ4-compressed batch
 * throws `KafkaJSNotImplemented` and crashes the consumer outright, not just
 * one message. Registered once, at module load, before any Kafka/Consumer
 * instance is constructed - CompressionCodecs is a process-wide registry, so
 * this must happen exactly once, here, not per-instance.
 */
CompressionCodecs[CompressionTypes.LZ4] = lz4Codec;

const NEXT_OFFSET = 1n;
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
  private readonly partitionsConsumedConcurrently: number;
  private connected = false;
  private lagPollTimer?: ReturnType<typeof setInterval>;

  constructor(config: KafkaConfig, logger: Logger, metrics: Metrics) {
    this.logger = logger;
    this.metrics = metrics;
    this.topic = config.auditTopic;
    this.groupId = config.groupId;
    this.fromBeginning = config.fromBeginning;
    this.lagPollIntervalMs = config.lagPollIntervalMs;
    this.partitionsConsumedConcurrently = config.partitionsConsumedConcurrently;
    this.kafka = new Kafka({
      clientId: config.clientId,
      brokers: config.brokers,
    });
    this.consumer = this.kafka.consumer({
      groupId: config.groupId,
      // qa-review-findings.md F-07: explicit rather than left at kafkajs's
      // own default - `config.service.ts`'s `loadConfiguration` validates
      // the retry/timeout settings that can block `eachMessage` against
      // this exact value, so the two must not silently diverge.
      sessionTimeout: config.sessionTimeoutMs,
    } satisfies ConsumerConfig);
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
    await this.consumer.subscribe({ topic: this.topic, fromBeginning: this.fromBeginning });
    this.logger.log(`Subscribed to ${this.topic}`, { serviceOperation: 'KafkaClient.subscribe' });
  }

  async run(onMessage: MessageHandler): Promise<void> {
    await this.consumer.run({
      autoCommit: false,
      // qa-review-findings.md F-08: kafkajs's own default is 1, which means
      // the `await` inside `eachMessage` for a retry burst on one partition
      // blocks every other partition on this instance too. kafkajs still
      // processes one message at a time *within* a partition, so raising
      // this changes nothing about per-partition ordering.
      partitionsConsumedConcurrently: this.partitionsConsumedConcurrently,
      eachMessage: async (payload) => {
        const { partition, message } = payload;
        const consumed: ConsumedMessage = {
          partition,
          offset: message.offset,
          key: message.key?.toString() ?? null,
          value: message.value?.toString() ?? null,
          headers: Object.fromEntries(Object.entries(message.headers ?? {}).map(([key, value]) => [key, headerToString(value)])),
          timestamp: message.timestamp,
          // qa-review-findings.md F-08: surfaced so a blocking retry burst
          // (`ingestion-consumer.service.ts`'s own `runTransientRetryBurst`/
          // `runPpaRetryBurst`) can heartbeat mid-burst rather than relying
          // solely on the session-timeout margin `config.service.ts`'s
          // cross-field invariant (F-07) computes. Called through `payload`
          // rather than a destructured reference - kafkajs types `heartbeat`
          // as a method, and extracting it unbound risks losing its `this`
          // even though this particular implementation happens not to need one.
          heartbeat: async () => {
            await payload.heartbeat();
          },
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
