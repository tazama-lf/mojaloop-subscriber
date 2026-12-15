// SPDX-License-Identifier: Apache-2.0
import { KafkaClient } from '../src/clients/kafka.client';
import type { KafkaConfig } from '../src/interfaces/config.interface';
import type { ConsumedMessage, MessageHandler } from '../src/interfaces/kafka.interface';
import type { Logger } from '../src/interfaces/logger.interface';
import type { Metrics } from '../src/interfaces/metrics.interface';

type EachMessageCallback = (payload: {
  partition: number;
  message: { offset: string; key: Buffer | null; value: Buffer | null; headers: Record<string, unknown>; timestamp: string };
  /** kafkajs's own real payload always carries this (qa-review-findings.md F-08) - required here too, not made optional for test convenience. */
  heartbeat: () => Promise<void>;
}) => Promise<void>;

/** kafkajs's own real event-name constants (node_modules/kafkajs/types/index.d.ts) - matched exactly, not arbitrary test strings, since `kafka.client.ts` destructures these off `consumer.events` at construction time. */
const CONSUMER_EVENTS = {
  CONNECT: 'consumer.connect',
  DISCONNECT: 'consumer.disconnect',
  CRASH: 'consumer.crash',
} as const;

/** A minimal real event emitter, not a jest.fn() stand-in - `kafka.client.ts` registers one listener per event at construction and this must actually invoke it, the same way kafkajs's own EventEmitter-backed `on`/emit does. */
const consumerListeners = new Map<string, Array<(event: { payload?: unknown }) => void>>();
const emitConsumerEvent = (eventName: string, event: { payload?: unknown } = {}): void => {
  for (const listener of consumerListeners.get(eventName) ?? []) listener(event);
};

const mockConsumer = {
  connect: jest.fn<Promise<void>, []>(),
  disconnect: jest.fn<Promise<void>, []>(),
  subscribe: jest.fn<Promise<void>, [unknown]>(),
  run: jest.fn<Promise<void>, [{ autoCommit: boolean; partitionsConsumedConcurrently: number; eachMessage: EachMessageCallback }]>(),
  commitOffsets: jest.fn<Promise<void>, [unknown]>(),
  pause: jest.fn(),
  resume: jest.fn(),
  events: { CRASH: 'consumer.crash', STOP: 'consumer.stop', DISCONNECT: 'consumer.disconnect', GROUP_JOIN: 'consumer.group_join' },
  on: jest.fn<() => void, [string, (event: { payload: { error: Error; restart: boolean } }) => void]>(),
};
/** Phase 6 (`plan.md` §9): the separate admin connection `mla_consumer_lag` polls through. */
const mockAdmin = {
  connect: jest.fn<Promise<void>, []>(),
  disconnect: jest.fn<Promise<void>, []>(),
  fetchTopicOffsets: jest.fn(),
  fetchOffsets: jest.fn(),
};
const mockConsumerFactory = jest.fn((_options: unknown) => mockConsumer);
const mockAdminFactory = jest.fn(() => mockAdmin);
const mockKafkaFactory = jest.fn((_options: unknown) => ({ consumer: mockConsumerFactory, admin: mockAdminFactory }));

jest.mock('kafkajs', () => ({
  Kafka: function Kafka(options: unknown) {
    return mockKafkaFactory(options);
  },
  // Real kafkajs exports these for pluggable compression codec registration
  // (src/clients/kafka.client.ts's own module-level LZ4 codec registration
  // needs them present at import time) - CompressionTypes.LZ4 = 3 matches
  // kafkajs's own real enum value, not an arbitrary mock choice.
  CompressionTypes: { None: 0, GZIP: 1, Snappy: 2, LZ4: 3, ZSTD: 4 },
  CompressionCodecs: {},
}));

jest.mock('kafka-lz4-lite', () => ({ codec: jest.fn() }));
jest.mock('kafkajs-snappy', () => jest.fn());

const LAG_POLL_INTERVAL_MS = 10_000;
const SESSION_TIMEOUT_MS = 30_000;
const PARTITIONS_CONSUMED_CONCURRENTLY = 4;

const config: KafkaConfig = {
  enabled: true,
  brokers: ['broker-1:9092', 'broker-2:9092'],
  clientId: 'cch-mla',
  groupId: 'cch-mla-dedicated',
  fromBeginning: false,
  auditTopic: 'topic-event-audit',
  lagPollIntervalMs: LAG_POLL_INTERVAL_MS,
  sessionTimeoutMs: SESSION_TIMEOUT_MS,
  partitionsConsumedConcurrently: PARTITIONS_CONSUMED_CONCURRENTLY,
};

const logger: Logger = { log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() };

const buildMetrics = (): jest.Mocked<Metrics> => ({
  incrementSkip: jest.fn(),
  incrementRejection: jest.fn(),
  incrementTokenizationFailure: jest.fn(),
  incrementForwarded: jest.fn(),
  incrementDeliveryOutcome: jest.fn(),
  setPiiBreakerState: jest.fn(),
  setPpaMtlsBypassed: jest.fn(),
  setPpaBreakerState: jest.fn(),
  setPartitionPaused: jest.fn(),
  setParkAgeSeconds: jest.fn(),
  clearParkAgeSeconds: jest.fn(),
  setConsumerLag: jest.fn(),
  observeAckLatencyMs: jest.fn(),
  incrementAlert: jest.fn(),
  incrementAlertDropped: jest.fn(),
  render: jest.fn(),
});

/** Every `connect()`-calling test starts the real (fake-timer-driven) lag-poll interval - swept up here so no test leaks a pending timer into the next one. Listeners are per-KafkaClient-instance in the real consumer.on() contract, so the fake registry is cleared too - otherwise a later test's `new KafkaClient(...)` would pile its listeners on top of an earlier instance's, and emitting would fire both. */
beforeEach(() => {
  jest.useFakeTimers();
  consumerListeners.clear();
});
afterEach(() => {
  jest.useRealTimers();
});

describe('KafkaClient', () => {
  it('builds the consumer against the configured brokers and the dedicated group id (R-18)', () => {
    new KafkaClient(config, logger, buildMetrics());

    expect(mockKafkaFactory).toHaveBeenCalledWith({ clientId: 'cch-mla', brokers: ['broker-1:9092', 'broker-2:9092'] });
    expect(mockConsumerFactory).toHaveBeenCalledWith({ groupId: 'cch-mla-dedicated', sessionTimeout: SESSION_TIMEOUT_MS });
  });

  it('reports disconnected before anything has connected', () => {
    expect(new KafkaClient(config, logger, buildMetrics()).isConnected()).toBe(false);
  });

  it('reports connected once kafkajs itself emits CONNECT, not merely once connect() resolves', async () => {
    mockConsumer.connect.mockResolvedValue(undefined);
    mockAdmin.connect.mockResolvedValue(undefined);
    const client = new KafkaClient(config, logger, buildMetrics());

    await client.connect();
    expect(client.isConnected()).toBe(false); // connect() resolving is not itself the signal - the CONNECT event is.
    emitConsumerEvent(CONSUMER_EVENTS.CONNECT);

    expect(mockConsumer.connect).toHaveBeenCalledTimes(1);
    expect(client.isConnected()).toBe(true);
    expect(logger.log).toHaveBeenCalledWith('Kafka consumer connected', { serviceOperation: 'KafkaClient.connect' });
  });

  it('stays disconnected when the broker connection fails, so readiness reports DOWN', async () => {
    mockConsumer.connect.mockRejectedValue(new Error('connection refused'));
    const client = new KafkaClient(config, logger, buildMetrics());

    await expect(client.connect()).rejects.toThrow('connection refused');
    expect(client.isConnected()).toBe(false);
  });

  it('reports disconnected once kafkajs itself emits DISCONNECT, not merely once disconnect() resolves', async () => {
    mockConsumer.connect.mockResolvedValue(undefined);
    mockAdmin.connect.mockResolvedValue(undefined);
    mockConsumer.disconnect.mockResolvedValue(undefined);
    mockAdmin.disconnect.mockResolvedValue(undefined);
    const client = new KafkaClient(config, logger, buildMetrics());
    await client.connect();
    emitConsumerEvent(CONSUMER_EVENTS.CONNECT);

    await client.disconnect();
    emitConsumerEvent(CONSUMER_EVENTS.DISCONNECT);

    expect(mockConsumer.disconnect).toHaveBeenCalledTimes(1);
    expect(mockAdmin.disconnect).toHaveBeenCalledTimes(1);
    expect(client.isConnected()).toBe(false);
    expect(logger.log).toHaveBeenCalledWith('Kafka consumer disconnected', { serviceOperation: 'KafkaClient.disconnect' });
  });

  it('flips to disconnected on a broker-initiated DISCONNECT mid-session, with neither connect() nor disconnect() called again', async () => {
    mockConsumer.connect.mockResolvedValue(undefined);
    mockAdmin.connect.mockResolvedValue(undefined);
    const client = new KafkaClient(config, logger, buildMetrics());
    await client.connect();
    emitConsumerEvent(CONSUMER_EVENTS.CONNECT);
    expect(client.isConnected()).toBe(true);

    emitConsumerEvent(CONSUMER_EVENTS.DISCONNECT);

    expect(client.isConnected()).toBe(false);
    expect(mockConsumer.disconnect).not.toHaveBeenCalled();
  });

  it('flips to disconnected and logs on CRASH, distinctly from a clean DISCONNECT', async () => {
    mockConsumer.connect.mockResolvedValue(undefined);
    mockAdmin.connect.mockResolvedValue(undefined);
    const client = new KafkaClient(config, logger, buildMetrics());
    await client.connect();
    emitConsumerEvent(CONSUMER_EVENTS.CONNECT);
    const crashError = new Error('heartbeat failed');

    emitConsumerEvent(CONSUMER_EVENTS.CRASH, { payload: { error: crashError, groupId: 'cch-mla-dedicated', restart: true } });

    expect(client.isConnected()).toBe(false);
    expect(logger.error).toHaveBeenCalledWith('Kafka consumer crashed', crashError, { serviceOperation: 'KafkaClient.crash' });
  });

  it('registers its CONNECT/DISCONNECT/CRASH listeners once, at construction, not once per connect() call', () => {
    mockConsumer.on.mockClear();

    new KafkaClient(config, logger, buildMetrics());

    const registeredEvents = mockConsumer.on.mock.calls.map(([eventName]) => eventName);
    expect(registeredEvents).toEqual([CONSUMER_EVENTS.CONNECT, CONSUMER_EVENTS.DISCONNECT, CONSUMER_EVENTS.CRASH]);
  });

  describe('subscribe', () => {
    it('subscribes to the configured audit topic with fromBeginning as configured (US-MLA-01 Method step 3)', async () => {
      mockConsumer.subscribe.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger, buildMetrics());

      await client.subscribe();

      expect(mockConsumer.subscribe).toHaveBeenCalledWith({ topic: 'topic-event-audit', fromBeginning: false });
      expect(logger.log).toHaveBeenCalledWith('Subscribed to topic-event-audit', { serviceOperation: 'KafkaClient.subscribe' });
    });

    it('passes fromBeginning through as configured, never hardcoded (N6)', async () => {
      mockConsumer.subscribe.mockResolvedValue(undefined);
      const client = new KafkaClient({ ...config, fromBeginning: true }, logger, buildMetrics());

      await client.subscribe();

      expect(mockConsumer.subscribe).toHaveBeenCalledWith({ topic: 'topic-event-audit', fromBeginning: true });
    });
  });

  describe('run', () => {
    it('runs with autoCommit: false - the offset contract is never delegated to the client library (N1)', async () => {
      mockConsumer.run.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger, buildMetrics());

      await client.run(jest.fn<Promise<void>, [ConsumedMessage]>());

      expect(mockConsumer.run).toHaveBeenCalledWith(expect.objectContaining({ autoCommit: false }));
    });

    it("runs with the configured partitionsConsumedConcurrently - kafkajs's own default of 1 couples one partition's retry burst to every other partition on this instance (qa-review-findings.md F-08)", async () => {
      mockConsumer.run.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger, buildMetrics());

      await client.run(jest.fn<Promise<void>, [ConsumedMessage]>());

      expect(mockConsumer.run).toHaveBeenCalledWith(
        expect.objectContaining({ partitionsConsumedConcurrently: PARTITIONS_CONSUMED_CONCURRENTLY }),
      );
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
          heartbeat: jest.fn(),
        });
      });
      const client = new KafkaClient(config, logger, buildMetrics());
      const handler = jest.fn<Promise<void>, [ConsumedMessage]>().mockResolvedValue(undefined);

      await client.run(handler);

      expect(handler).toHaveBeenCalledWith(
        expect.objectContaining({
          partition: 2,
          offset: '76316',
          key: 'a580cd32c3e1dab6c8339d2f499afdfd',
          value: '{"content":{}}',
          headers: { 'fspiop-source': 'test-egp-dfsp', traceparent: 'already-a-string', missing: undefined },
          timestamp: '1786460417130',
        }),
      );
    });

    it("surfaces kafkajs's own per-call heartbeat on the ConsumedMessage - calling it reaches the real kafkajs function, not a no-op (qa-review-findings.md F-08)", async () => {
      const kafkaHeartbeat = jest.fn<Promise<void>, []>().mockResolvedValue(undefined);
      mockConsumer.run.mockImplementation(async ({ eachMessage }) => {
        await eachMessage({
          partition: 0,
          message: { offset: '1', key: null, value: null, headers: {}, timestamp: '1' },
          heartbeat: kafkaHeartbeat,
        });
      });
      const client = new KafkaClient(config, logger, buildMetrics());
      const handler = jest.fn<Promise<void>, [ConsumedMessage]>().mockResolvedValue(undefined);

      await client.run(handler);
      const [consumed] = handler.mock.calls[0] as [ConsumedMessage];
      await consumed.heartbeat();

      expect(kafkaHeartbeat).toHaveBeenCalledTimes(1);
    });

    it('reports a null key and value rather than the string "null" (party-lookup GETs and similar carry no body)', async () => {
      mockConsumer.run.mockImplementation(async ({ eachMessage }) => {
        await eachMessage({
          partition: 0,
          message: { offset: '1', key: null, value: null, headers: {}, timestamp: '1' },
          heartbeat: jest.fn(),
        });
      });
      const client = new KafkaClient(config, logger, buildMetrics());
      const handler = jest.fn<Promise<void>, [ConsumedMessage]>().mockResolvedValue(undefined);

      await client.run(handler);

      expect(handler).toHaveBeenCalledWith(expect.objectContaining({ key: null, value: null }));
    });

    it('defaults to no headers rather than throwing on the legacy message-set format, which carries none', async () => {
      mockConsumer.run.mockImplementation(async ({ eachMessage }) => {
        await eachMessage({
          partition: 0,
          message: { offset: '1', key: null, value: null, headers: undefined as unknown as Record<string, unknown>, timestamp: '1' },
          heartbeat: jest.fn(),
        });
      });
      const client = new KafkaClient(config, logger, buildMetrics());
      const handler = jest.fn<Promise<void>, [ConsumedMessage]>().mockResolvedValue(undefined);

      await client.run(handler);

      expect(handler).toHaveBeenCalledWith(expect.objectContaining({ headers: {} }));
    });

    it('takes the first entry of a repeated header rather than throwing (kafkajs allows an array value)', async () => {
      mockConsumer.run.mockImplementation(async ({ eachMessage }) => {
        await eachMessage({
          partition: 0,
          message: { offset: '1', key: null, value: null, headers: { repeated: [Buffer.from('first'), 'second'] }, timestamp: '1' },
          heartbeat: jest.fn(),
        });
      });
      const client = new KafkaClient(config, logger, buildMetrics());
      const handler = jest.fn<Promise<void>, [ConsumedMessage]>().mockResolvedValue(undefined);

      await client.run(handler);

      expect(handler).toHaveBeenCalledWith(expect.objectContaining({ headers: { repeated: 'first' } }));
    });
  });

  describe('advance', () => {
    it('commits one past the consumed offset - Kafka’s own "next record to read" contract', async () => {
      mockConsumer.commitOffsets.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger, buildMetrics());

      await client.advance(2, '76316');

      expect(mockConsumer.commitOffsets).toHaveBeenCalledWith([{ topic: 'topic-event-audit', partition: 2, offset: '76317' }]);
    });

    it('does the +1 in BigInt, not Number - correct even past Number.MAX_SAFE_INTEGER', async () => {
      mockConsumer.commitOffsets.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger, buildMetrics());

      await client.advance(0, '9007199254740993');

      expect(mockConsumer.commitOffsets).toHaveBeenCalledWith([{ topic: 'topic-event-audit', partition: 0, offset: '9007199254740994' }]);
    });
  });

  describe('pause / resume', () => {
    it('pauses the given partition on the configured topic, sets mla_partition_paused, and logs it (US-MLA-07 primitive)', () => {
      const metrics = buildMetrics();
      const client = new KafkaClient(config, logger, metrics);

      client.pause(5);

      expect(mockConsumer.pause).toHaveBeenCalledWith([{ topic: 'topic-event-audit', partitions: [5] }]);
      expect(metrics.setPartitionPaused).toHaveBeenCalledWith(5, true);
      expect(logger.warn).toHaveBeenCalledWith('Paused partition 5', { serviceOperation: 'KafkaClient.pause' });
    });

    it('resumes the given partition on the configured topic, clears mla_partition_paused, and logs it', () => {
      const metrics = buildMetrics();
      const client = new KafkaClient(config, logger, metrics);

      client.resume(5);

      expect(mockConsumer.resume).toHaveBeenCalledWith([{ topic: 'topic-event-audit', partitions: [5] }]);
      expect(metrics.setPartitionPaused).toHaveBeenCalledWith(5, false);
      expect(logger.log).toHaveBeenCalledWith('Resumed partition 5', { serviceOperation: 'KafkaClient.resume' });
    });
  });

  /**
   * Phase 6 (`plan.md` §9, US-MON-01): `mla_consumer_lag` per partition -
   * broker high-water mark minus this group's own *committed* offset (this
   * class's own comment on why committed, not fetch position). One admin
   * poll tick, driven by the fake-timer interval `connect()` starts.
   */
  describe('consumer lag polling', () => {
    const connectAndFlush = async (client: KafkaClient): Promise<void> => {
      mockConsumer.connect.mockResolvedValue(undefined);
      mockAdmin.connect.mockResolvedValue(undefined);
      await client.connect();
      await jest.advanceTimersByTimeAsync(LAG_POLL_INTERVAL_MS);
    };

    it('reports high-water-mark minus committed offset per partition', async () => {
      mockAdmin.fetchTopicOffsets.mockResolvedValue([
        { partition: 0, offset: '100', high: '100', low: '0' },
        { partition: 1, offset: '50', high: '50', low: '0' },
      ]);
      mockAdmin.fetchOffsets.mockResolvedValue([
        {
          topic: 'topic-event-audit',
          partitions: [
            { partition: 0, offset: '70', metadata: null },
            { partition: 1, offset: '50', metadata: null },
          ],
        },
      ]);
      const metrics = buildMetrics();
      const client = new KafkaClient(config, logger, metrics);

      await connectAndFlush(client);

      expect(metrics.setConsumerLag).toHaveBeenCalledWith(0, 30);
      expect(metrics.setConsumerLag).toHaveBeenCalledWith(1, 0);
    });

    it('reports zero lag for a partition with no committed offset yet, when fromBeginning is false - the same point kafkajs itself starts consuming from', async () => {
      mockAdmin.fetchTopicOffsets.mockResolvedValue([{ partition: 3, offset: '500', high: '500', low: '0' }]);
      mockAdmin.fetchOffsets.mockResolvedValue([
        { topic: 'topic-event-audit', partitions: [{ partition: 3, offset: '-1', metadata: null }] },
      ]);
      const metrics = buildMetrics();
      const client = new KafkaClient(config, logger, metrics);

      await connectAndFlush(client);

      expect(metrics.setConsumerLag).toHaveBeenCalledWith(3, 0);
    });

    it('reports the full high-low backlog for a partition with no committed offset yet, when fromBeginning is true', async () => {
      mockAdmin.fetchTopicOffsets.mockResolvedValue([{ partition: 3, offset: '500', high: '500', low: '200' }]);
      mockAdmin.fetchOffsets.mockResolvedValue([
        { topic: 'topic-event-audit', partitions: [{ partition: 3, offset: '-1', metadata: null }] },
      ]);
      const metrics = buildMetrics();
      const client = new KafkaClient({ ...config, fromBeginning: true }, logger, metrics);

      await connectAndFlush(client);

      expect(metrics.setConsumerLag).toHaveBeenCalledWith(3, 300);
    });

    it('polls again on the next tick, not just once', async () => {
      mockAdmin.fetchTopicOffsets.mockResolvedValue([{ partition: 0, offset: '10', high: '10', low: '0' }]);
      mockAdmin.fetchOffsets.mockResolvedValue([
        { topic: 'topic-event-audit', partitions: [{ partition: 0, offset: '10', metadata: null }] },
      ]);
      const client = new KafkaClient(config, logger, buildMetrics());
      await connectAndFlush(client);

      await jest.advanceTimersByTimeAsync(LAG_POLL_INTERVAL_MS);

      expect(mockAdmin.fetchTopicOffsets).toHaveBeenCalledTimes(2);
    });

    it('logs a poll failure and keeps polling, rather than crashing the process', async () => {
      mockAdmin.fetchTopicOffsets.mockRejectedValueOnce(new Error('admin unreachable')).mockResolvedValue([]);
      mockAdmin.fetchOffsets.mockResolvedValue([]);
      const client = new KafkaClient(config, logger, buildMetrics());

      await connectAndFlush(client);

      expect(logger.error).toHaveBeenCalledWith('Failed to poll consumer lag', expect.any(Error), { serviceOperation: 'KafkaClient.lag' });

      await jest.advanceTimersByTimeAsync(LAG_POLL_INTERVAL_MS);
      expect(mockAdmin.fetchTopicOffsets).toHaveBeenCalledTimes(2);
    });

    it('stops polling once disconnected', async () => {
      mockAdmin.fetchTopicOffsets.mockResolvedValue([]);
      mockAdmin.fetchOffsets.mockResolvedValue([]);
      mockConsumer.disconnect.mockResolvedValue(undefined);
      mockAdmin.disconnect.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger, buildMetrics());
      await connectAndFlush(client);
      const pollsBeforeDisconnect = mockAdmin.fetchTopicOffsets.mock.calls.length;

      await client.disconnect();
      await jest.advanceTimersByTimeAsync(LAG_POLL_INTERVAL_MS * 3);

      expect(mockAdmin.fetchTopicOffsets.mock.calls.length).toBe(pollsBeforeDisconnect);
    });
  });
  describe('consumer state and liveness (CCH UAT round 5 D4)', () => {
    const GRACE_MS = 60_000;
    type Listener = (event: { payload: { error: Error; restart: boolean } }) => void;
    const emit = (eventName: string, payload: { error: Error; restart: boolean } = { error: new Error('x'), restart: false }): void => {
      const listener = mockConsumer.on.mock.calls.filter(([name]) => name === eventName).at(-1)?.[1] as Listener | undefined;
      if (listener === undefined) throw new Error(`no listener for ${eventName}`);
      listener({ payload });
    };
    const connected = async (): Promise<KafkaClient> => {
      mockConsumer.connect.mockResolvedValue(undefined);
      mockAdmin.connect.mockResolvedValue(undefined);
      const client = new KafkaClient(config, logger, buildMetrics());
      await client.connect();
      return client;
    };

    it('is alive from construction, before anything has stopped', () => {
      expect(new KafkaClient(config, logger, buildMetrics()).isConsumerAlive()).toBe(true);
    });

    it('fails liveness at once when the consumer crashes and kafkajs will not restart it', async () => {
      const client = await connected();

      emit('consumer.crash', { error: new Error('not retriable'), restart: false });

      expect(client.isConsumerAlive()).toBe(false);
      expect(client.isConnected()).toBe(false);
    });

    it('stays alive through a crash kafkajs restarts, as long as the consumer rejoins within the grace window', async () => {
      const client = await connected();
      const t0 = Date.now();

      emit('consumer.stop');
      emit('consumer.disconnect');
      emit('consumer.crash', { error: new Error('broker gone'), restart: true });

      expect(client.isConsumerAlive(t0 + GRACE_MS - 1)).toBe(true);
      expect(client.isConnected()).toBe(false);

      emit('consumer.group_join');

      expect(client.isConsumerAlive(t0 + GRACE_MS * 10)).toBe(true);
      expect(client.isConnected()).toBe(true);
    });

    it('fails liveness once a stopped consumer has not rejoined within the grace window', async () => {
      const client = await connected();
      const t0 = Date.now();

      emit('consumer.stop');

      expect(client.isConsumerAlive(t0 + GRACE_MS)).toBe(false);
    });

    it('does not recover from a non-restartable crash on a later group join', async () => {
      const client = await connected();

      emit('consumer.crash', { error: new Error('fatal'), restart: false });
      emit('consumer.group_join');

      expect(client.isConsumerAlive()).toBe(false);
    });

    it('fails liveness when marked failed, e.g. after a startup failure nothing retries', () => {
      const client = new KafkaClient(config, logger, buildMetrics());

      client.markFailed('failed at startup');

      expect(client.isConsumerAlive()).toBe(false);
      expect(logger.error).toHaveBeenCalledWith('Kafka consumer failed at startup', undefined, {
        serviceOperation: 'KafkaClient.consumerState',
      });
    });

    it('ignores the stop and disconnect its own shutdown causes', async () => {
      mockConsumer.disconnect.mockResolvedValue(undefined);
      mockAdmin.disconnect.mockResolvedValue(undefined);
      const client = await connected();
      const t0 = Date.now();

      await client.disconnect();
      emit('consumer.stop');
      emit('consumer.disconnect');

      expect(client.isConsumerAlive(t0 + GRACE_MS * 10)).toBe(true);
    });
  });
});
