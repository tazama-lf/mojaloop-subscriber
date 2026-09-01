// SPDX-License-Identifier: Apache-2.0
import { Kafka, type Consumer } from 'kafkajs';
import type { KafkaConfig } from '../interfaces/config.interface';
import type { KafkaConnection } from '../interfaces/kafka.interface';
import type { Logger } from '../interfaces/logger.interface';

/**
 * Connection lifecycle for the audit-topic consumer.
 *
 * Phase 0 scope only: connect, disconnect, and report whether the connection is
 * up, which is what `/health/ready` needs (plan.md §3.3). It deliberately does
 * not subscribe, consume, or commit - ingestion is US-MLA-01 in Phase 2, where
 * `autoCommit: false` and explicit advance/pause/resume are introduced together
 * with the offset contract they protect (plan.md §5).
 */
export class KafkaClient implements KafkaConnection {
  private readonly consumer: Consumer;
  private readonly logger: Logger;
  private connected = false;

  constructor(config: KafkaConfig, logger: Logger) {
    this.logger = logger;
    this.consumer = new Kafka({
      clientId: config.clientId,
      brokers: config.brokers,
    }).consumer({
      /**
       * R-18: a dedicated group. A reused DRPP-internal group name can steal
       * partition assignments from a live payment-path handler - the one
       * misconfiguration here capable of affecting live payments. The value is
       * externally configured and issued by CCH (plan.md §13.2).
       */
      groupId: config.groupId,
    });
  }

  async connect(): Promise<void> {
    await this.consumer.connect();
    this.connected = true;
    this.logger.log('Kafka consumer connected', 'KafkaClient.connect');
  }

  async disconnect(): Promise<void> {
    await this.consumer.disconnect();
    this.connected = false;
    this.logger.log('Kafka consumer disconnected', 'KafkaClient.disconnect');
  }

  isConnected(): boolean {
    return this.connected;
  }
}
