// SPDX-License-Identifier: Apache-2.0
import { KafkaClient } from '../src/clients/kafka.client';
import type { KafkaConfig } from '../src/interfaces/config.interface';
import type { ConsumedMessage, MessageHandler } from '../src/interfaces/kafka.interface';
import type { Logger } from '../src/interfaces/logger.interface';

type EachMessageCallback = (payload: {
  partition: number;
  message: { offset: string; key: Buffer | null; value: Buffer | null; headers: Record<string, unknown>; timestamp: string };
}) => Promise<void>;

const mockConsumer = {
  connect: jest.fn<Promise<void>, []>(),
  disconnect: jest.fn<Promise<void>, []>(),
  subscribe: jest.fn<Promise<void>, [unknown]>(),
  run: jest.fn<Promise<void>, [{ autoCommit: boolean; eachMessage: EachMessageCallback }]>(),
  commitOffsets: jest.fn<Promise<void>, [unknown]>(),
  pause: jest.fn(),
  resume: jest.fn(),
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
    expect(logger.log).toHaveBeenCalledWith('Kafka consumer connected', { serviceOperation: 'KafkaClient.connect' });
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
    expect(logger.log).toHaveBeenCalledWith('Kafka consumer disconnected', { serviceOperation: 'KafkaClient.disconnect' });
  });

  describe('subscribe', () => {
    it('subscribes to the configured audit topic with fromBeginning as configured (US-MLA-01 Method step 3)', async () => {
      mockConsumer.subscribe.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger);

      await client.subscribe();

      expect(mockConsumer.subscribe).toHaveBeenCalledWith({ topic: 'topic-event-audit', fromBeginning: false });
      expect(logger.log).toHaveBeenCalledWith('Subscribed to topic-event-audit', { serviceOperation: 'KafkaClient.subscribe' });
    });

    it('passes fromBeginning through as configured, never hardcoded (N6)', async () => {
      mockConsumer.subscribe.mockResolvedValue(undefined);
      const client = new KafkaClient({ ...config, fromBeginning: true }, logger);

      await client.subscribe();

      expect(mockConsumer.subscribe).toHaveBeenCalledWith({ topic: 'topic-event-audit', fromBeginning: true });
    });
  });

  describe('run', () => {
    it('runs with autoCommit: false - the offset contract is never delegated to the client library (N1)', async () => {
      mockConsumer.run.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger);

      await client.run(jest.fn<Promise<void>, [ConsumedMessage]>());

      expect(mockConsumer.run).toHaveBeenCalledWith(expect.objectContaining({ autoCommit: false }));
    });

    it('translates a kafkajs message into a ConsumedMessage and hands it to the handler', async () => {
      mockConsumer.run.mockImplementation(async ({ eachMessage }) => {
        await eachMessage({
          partition: 2,
          message: {
            offset: '76316',
            key: Buffer.from('a580cd32c3e1dab6c8339d2f499afdfd'),
            value: Buffer.from('{"content":{}}'),
            headers: { 'fspiop-source': Buffer.from('test-egp-dfsp'), traceparent: 'already-a-string', missing: undefined },
            timestamp: '1786460417130',
          },
        });
      });
      const client = new KafkaClient(config, logger);
      const handler = jest.fn<Promise<void>, [ConsumedMessage]>().mockResolvedValue(undefined);

      await client.run(handler);

      expect(handler).toHaveBeenCalledWith({
        partition: 2,
        offset: '76316',
        key: 'a580cd32c3e1dab6c8339d2f499afdfd',
        value: '{"content":{}}',
        headers: { 'fspiop-source': 'test-egp-dfsp', traceparent: 'already-a-string', missing: undefined },
        timestamp: '1786460417130',
      });
    });

    it('reports a null key and value rather than the string "null" (party-lookup GETs and similar carry no body)', async () => {
      mockConsumer.run.mockImplementation(async ({ eachMessage }) => {
        await eachMessage({
          partition: 0,
          message: { offset: '1', key: null, value: null, headers: {}, timestamp: '1' },
        });
      });
      const client = new KafkaClient(config, logger);
      const handler = jest.fn<Promise<void>, [ConsumedMessage]>().mockResolvedValue(undefined);

      await client.run(handler);

      expect(handler).toHaveBeenCalledWith(expect.objectContaining({ key: null, value: null }));
    });

    it('defaults to no headers rather than throwing on the legacy message-set format, which carries none', async () => {
      mockConsumer.run.mockImplementation(async ({ eachMessage }) => {
        await eachMessage({
          partition: 0,
          message: { offset: '1', key: null, value: null, headers: undefined as unknown as Record<string, unknown>, timestamp: '1' },
        });
      });
      const client = new KafkaClient(config, logger);
      const handler = jest.fn<Promise<void>, [ConsumedMessage]>().mockResolvedValue(undefined);

      await client.run(handler);

      expect(handler).toHaveBeenCalledWith(expect.objectContaining({ headers: {} }));
    });

    it('takes the first entry of a repeated header rather than throwing (kafkajs allows an array value)', async () => {
      mockConsumer.run.mockImplementation(async ({ eachMessage }) => {
        await eachMessage({
          partition: 0,
          message: { offset: '1', key: null, value: null, headers: { repeated: [Buffer.from('first'), 'second'] }, timestamp: '1' },
        });
      });
      const client = new KafkaClient(config, logger);
      const handler = jest.fn<Promise<void>, [ConsumedMessage]>().mockResolvedValue(undefined);

      await client.run(handler);

      expect(handler).toHaveBeenCalledWith(expect.objectContaining({ headers: { repeated: 'first' } }));
    });
  });

  describe('advance', () => {
    it('commits one past the consumed offset - Kafka’s own "next record to read" contract', async () => {
      mockConsumer.commitOffsets.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger);

      await client.advance(2, '76316');

      expect(mockConsumer.commitOffsets).toHaveBeenCalledWith([{ topic: 'topic-event-audit', partition: 2, offset: '76317' }]);
    });

    it('does the +1 in BigInt, not Number - correct even past Number.MAX_SAFE_INTEGER', async () => {
      mockConsumer.commitOffsets.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger);

      await client.advance(0, '9007199254740993');

      expect(mockConsumer.commitOffsets).toHaveBeenCalledWith([{ topic: 'topic-event-audit', partition: 0, offset: '9007199254740994' }]);
    });
  });

  describe('pause / resume', () => {
    it('pauses the given partition on the configured topic and logs it (US-MLA-07 primitive)', () => {
      const client = new KafkaClient(config, logger);

      client.pause(5);

      expect(mockConsumer.pause).toHaveBeenCalledWith([{ topic: 'topic-event-audit', partitions: [5] }]);
      expect(logger.warn).toHaveBeenCalledWith('Paused partition 5', { serviceOperation: 'KafkaClient.pause' });
    });

    it('resumes the given partition on the configured topic and logs it', () => {
      const client = new KafkaClient(config, logger);

      client.resume(5);

      expect(mockConsumer.resume).toHaveBeenCalledWith([{ topic: 'topic-event-audit', partitions: [5] }]);
      expect(logger.log).toHaveBeenCalledWith('Resumed partition 5', { serviceOperation: 'KafkaClient.resume' });
    });
  });
});
