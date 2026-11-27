// SPDX-License-Identifier: Apache-2.0
import { Kafka, CompressionCodecs, CompressionTypes, type Admin, type Consumer, type ConsumerConfig } from 'kafkajs';
import { codec as lz4Codec } from 'kafka-lz4-lite';
import SnappyCodec from 'kafkajs-snappy';
import type { KafkaConfig } from '../interfaces/config.interface';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../interfaces/kafka.interface';
import type { Logger } from '../interfaces/logger.interface';
import type { Metrics } from '../interfaces/metrics.interface';

/**
 * `topic-event-audit` producers compress with LZ4, which kafkajs does not ship a codec for -
 * unregistered, every fetch containing an LZ4 batch throws and crashes the consumer outright.
 * Snappy is registered for the same reason: it is the default for common producers (rpk among
 * them), and one Snappy batch would otherwise stop consumption for good (KafkaJSNotImplemented
 * is not retriable). ZSTD is not registered; its codec needs a native binding.
 */
CompressionCodecs[CompressionTypes.LZ4] = lz4Codec;
CompressionCodecs[CompressionTypes.Snappy] = SnappyCodec;

const NEXT_OFFSET = 1n;
const NO_COMMITTED_OFFSET = '-1';
const NO_LAG = 0;

/**
 * How long the consumer may stay stopped outside a shutdown before liveness fails. kafkajs
 * disconnects (STOP, DISCONNECT) before emitting CRASH even when it restarts the consumer
 * itself after a retriable error, so a brief stop is normal; one that outlasts this window is
 * a consumer that is not coming back without a process restart.
 */
const CONSUMER_STOPPED_GRACE_MS = 60_000;

/** The array case is not something this topic has ever produced - handled defensively by taking the first entry rather than left to throw. */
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
  private shuttingDown = false;
  private stoppedSince?: number;
  private failed = false;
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
      // Explicit rather than left at kafkajs's own default - loadConfiguration validates retry/timeout settings against this exact value.
      sessionTimeout: config.sessionTimeoutMs,
    } satisfies ConsumerConfig);
    this.admin = this.kafka.admin();
    this.watchConsumerState();
  }

  private watchConsumerState(): void {
    const { CRASH, STOP, DISCONNECT, GROUP_JOIN } = this.consumer.events;
    this.consumer.on(GROUP_JOIN, () => {
      if (this.stoppedSince !== undefined && !this.failed) {
        this.logger.log('Kafka consumer rejoined its group', { serviceOperation: 'KafkaClient.consumerState' });
      }
      if (!this.failed) this.stoppedSince = undefined;
    });
    this.consumer.on(STOP, () => {
      this.markStopped('stopped');
    });
    this.consumer.on(DISCONNECT, () => {
      this.markStopped('disconnected');
    });
    this.consumer.on(CRASH, (event) => {
      const { error, restart } = event.payload;
      if (restart) {
        this.markStopped(`crashed, kafkajs restarting it: ${error.message}`);
      } else {
        this.markFailed(`crashed and will not restart: ${error.message}`);
      }
    });
  }

  private markStopped(reason: string): void {
    if (this.shuttingDown) return;
    this.stoppedSince ??= Date.now();
    this.logger.warn(`Kafka consumer ${reason}`, { serviceOperation: 'KafkaClient.consumerState' });
  }

  /** The consumer will not consume again in this process; liveness fails so the orchestrator restarts it. */
  markFailed(reason: string): void {
    if (this.shuttingDown) return;
    this.failed = true;
    this.stoppedSince ??= Date.now();
    this.logger.error(`Kafka consumer ${reason}`, undefined, { serviceOperation: 'KafkaClient.consumerState' });
  }

  isConsumerAlive(now: number = Date.now()): boolean {
    if (this.failed) return false;
    return this.stoppedSince === undefined || now - this.stoppedSince < CONSUMER_STOPPED_GRACE_MS;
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
    this.shuttingDown = true;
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
    return this.connected && this.stoppedSince === undefined && !this.failed;
  }

  async subscribe(): Promise<void> {
    await this.consumer.subscribe({ topic: this.topic, fromBeginning: this.fromBeginning });
    this.logger.log(`Subscribed to ${this.topic}`, { serviceOperation: 'KafkaClient.subscribe' });
  }

  async run(onMessage: MessageHandler): Promise<void> {
    await this.consumer.run({
      autoCommit: false,
      // kafkajs's own default is 1, which blocks every other partition on a retry burst; raising this changes nothing about per-partition ordering.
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
          // Surfaced so a blocking retry burst can heartbeat mid-burst. Called through `payload`, not destructured - kafkajs types `heartbeat` as a method and extracting it unbound risks losing `this`.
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
