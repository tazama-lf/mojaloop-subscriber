// SPDX-License-Identifier: Apache-2.0
import { KafkaClient } from '../src/clients/kafka.client';
import type { KafkaConfig } from '../src/interfaces/config.interface';
import type { Logger } from '../src/interfaces/logger.interface';

const mockConsumer = {
  connect: jest.fn<Promise<void>, []>(),
  disconnect: jest.fn<Promise<void>, []>(),
};
const mockConsumerFactory = jest.fn((_options: unknown) => mockConsumer);
const mockKafkaFactory = jest.fn((_options: unknown) => ({ consumer: mockConsumerFactory }));

jest.mock('kafkajs', () => ({
  Kafka: function Kafka(options: unknown) {
    return mockKafkaFactory(options);
  },
}));

const config: KafkaConfig = {
  enabled: true,
  brokers: ['broker-1:9092', 'broker-2:9092'],
  clientId: 'cch-mla',
  groupId: 'cch-mla-dedicated',
  fromBeginning: false,
  auditTopic: 'topic-event-audit',
};

const logger: Logger = { log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() };

describe('KafkaClient', () => {
  it('builds the consumer against the configured brokers and the dedicated group id (R-18)', () => {
    new KafkaClient(config, logger);

    expect(mockKafkaFactory).toHaveBeenCalledWith({ clientId: 'cch-mla', brokers: ['broker-1:9092', 'broker-2:9092'] });
    expect(mockConsumerFactory).toHaveBeenCalledWith({ groupId: 'cch-mla-dedicated' });
  });

  it('reports disconnected before anything has connected', () => {
    expect(new KafkaClient(config, logger).isConnected()).toBe(false);
  });

  it('reports connected once the broker connection succeeds', async () => {
    mockConsumer.connect.mockResolvedValue(undefined);
    const client = new KafkaClient(config, logger);

    await client.connect();

    expect(mockConsumer.connect).toHaveBeenCalledTimes(1);
    expect(client.isConnected()).toBe(true);
    expect(logger.log).toHaveBeenCalledWith('Kafka consumer connected', 'KafkaClient.connect');
  });

  it('stays disconnected when the broker connection fails, so readiness reports DOWN', async () => {
    mockConsumer.connect.mockRejectedValue(new Error('connection refused'));
    const client = new KafkaClient(config, logger);

    await expect(client.connect()).rejects.toThrow('connection refused');
    expect(client.isConnected()).toBe(false);
  });

  it('reports disconnected after disconnecting', async () => {
    mockConsumer.connect.mockResolvedValue(undefined);
    mockConsumer.disconnect.mockResolvedValue(undefined);
    const client = new KafkaClient(config, logger);
    await client.connect();

    await client.disconnect();

    expect(mockConsumer.disconnect).toHaveBeenCalledTimes(1);
    expect(client.isConnected()).toBe(false);
    expect(logger.log).toHaveBeenCalledWith('Kafka consumer disconnected', 'KafkaClient.disconnect');
  });
});
