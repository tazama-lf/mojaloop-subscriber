// SPDX-License-Identifier: Apache-2.0
import { Kafka, type Consumer, type ConsumerConfig } from 'kafkajs';
import type { KafkaConfig } from '../interfaces/config.interface';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../interfaces/kafka.interface';
import type { Logger } from '../interfaces/logger.interface';

/** kafkajs's own convention: commit the offset of the *next* record to read, one past what was consumed. */
const NEXT_OFFSET = 1n;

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
 */
export class KafkaClient implements KafkaConnection {
  private readonly consumer: Consumer;
  private readonly logger: Logger;
  private readonly topic: string;
  private readonly fromBeginning: boolean;
  private connected = false;

  constructor(config: KafkaConfig, logger: Logger) {
    this.logger = logger;
    this.topic = config.auditTopic;
    this.fromBeginning = config.fromBeginning;
    this.consumer = new Kafka({
      clientId: config.clientId,
      brokers: config.brokers,
    }).consumer({
      /**
       * R-18: a dedicated group. A reused DRPP-internal group name can steal
       * partition assignments from a live payment-path handler - the one
       * misconfiguration here capable of affecting live payments. The value is
       * externally configured and issued by CCH (plan.md §13.2). `subscribe`
       * below is where this group first actually joins the topic.
       */
      groupId: config.groupId,
    } satisfies ConsumerConfig);
  }

  async connect(): Promise<void> {
    await this.consumer.connect();
    this.connected = true;
    this.logger.log('Kafka consumer connected', { serviceOperation: 'KafkaClient.connect' });
  }

  async disconnect(): Promise<void> {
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
    this.logger.warn(`Paused partition ${String(partition)}`, { serviceOperation: 'KafkaClient.pause' });
  }

  resume(partition: number): void {
    this.consumer.resume([{ topic: this.topic, partitions: [partition] }]);
    this.logger.log(`Resumed partition ${String(partition)}`, { serviceOperation: 'KafkaClient.resume' });
  }
}
