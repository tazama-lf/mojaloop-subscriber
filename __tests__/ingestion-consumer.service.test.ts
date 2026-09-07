// SPDX-License-Identifier: Apache-2.0
import { createIngestionHandler } from '../src/services/ingestion-consumer.service';
import * as envelopeSchemaValidatorService from '../src/services/envelope-schema-validator.service';
import * as ingestionService from '../src/services/ingestion.service';
import * as jwsVerificationService from '../src/services/jws-verification.service';
import { PiiCircuitBreaker } from '../src/services/pii-circuit-breaker.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { Configuration } from '../src/interfaces/config.interface';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../src/interfaces/kafka.interface';
import type { PublicKeyStore } from '../src/interfaces/jws.interface';
import type { Logger } from '../src/interfaces/logger.interface';
import type { PiiSecretLookupResult, PiiSecretStore } from '../src/interfaces/pii.interface';
import type { PpaClient, PpaDeliveryResult } from '../src/interfaces/ppa.interface';
import classificationCases from './fixtures/curated/classification-cases.json';
import fxQuoteRejections from './fixtures/curated/fxquote-rejections.json';

interface CaptureRecord {
  value: { payload: AuditRecordBody };
}

const findRecord = (records: CaptureRecord[], operation: string | undefined, action: 'start' | 'egress'): AuditRecordBody => {
  const record = records.find(
    (r) => r.value.payload.metadata.trace.tags.operation === operation && r.value.payload.metadata.event.action === action,
  );
  if (record === undefined) {
    throw new Error(`fixture is missing operation="${String(operation)}" action="${action}" - update the test, not the code`);
  }
  return record.value.payload;
};

const cases = classificationCases as unknown as CaptureRecord[];
const fxRejections = fxQuoteRejections as unknown as CaptureRecord[];

const toMessage = (record: AuditRecordBody, partition = 2, offset = '76316'): ConsumedMessage => ({
  partition,
  offset,
  key: 'test-key',
  value: JSON.stringify(record),
  headers: {},
  timestamp: '1786460417130',
});

type MockKafka = jest.Mocked<Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>>;

const buildKafka = (): MockKafka => ({
  advance: jest.fn().mockResolvedValue(undefined),
  pause: jest.fn(),
  resume: jest.fn(),
});
const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });
/**
 * Real JWS verification is `jws-verification.service.test.ts`'s job, not
 * this wrapper's - every test here that needs to reach `forwarded` spies on
 * `verifyJws` directly (mirroring this file's own established
 * `processRecord` spy below), so this fake's `getKey` is never actually
 * consulted; it exists only to satisfy `createIngestionHandler`'s port.
 */
const buildKeyStore = (): jest.Mocked<PublicKeyStore> => ({ getKey: jest.fn().mockReturnValue({ outcome: 'not-found' }) });
/** Same role as `buildKeyStore` above, for the PII secret port - real tokenization behaviour is `tokenization.service.test.ts`'s job. */
const buildSecretStore = (): jest.Mocked<PiiSecretStore> => ({
  getSecret: jest.fn().mockReturnValue({ outcome: 'available', secret: Buffer.from('test-secret') }),
});
/** Same role again, for the PPA delivery port - real HTTP classification is `ppa.client.test.ts`'s job. Defaults to `success` so every test that does not itself exercise `plan.md` §8's offset-gate keeps its pre-Phase-5 "reaches forwarded, advances" shape unchanged. */
const buildPpaClient = (result: PpaDeliveryResult = { outcome: 'success' }): jest.Mocked<PpaClient> => ({
  deliver: jest.fn().mockResolvedValue(result),
});

/** Small, fast values for the tests that actually exercise timing - `plan.md` §7.1 #1's real defaults (1s/2s/4s, 10s reprobe) would make this suite slow without changing anything the tests assert. */
const buildPiiRetryConfig = (
  overrides: Partial<Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'>> = {},
): Pick<Configuration['pii'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'> => ({
  maxRetries: 2,
  retryBaseMs: 10,
  circuitBreakerThreshold: 5,
  reprobeIntervalMs: 20,
  ...overrides,
});

const buildBreaker = (threshold = 5): PiiCircuitBreaker => new PiiCircuitBreaker(threshold);

/** Same role as `buildPiiRetryConfig` above, for the PPA delivery retry burst (`runPpaRetryBurst`, `plan.md` §8) - small, fast values so a test that exhausts the burst does not actually wait out real backoff. */
const buildPpaRetryConfig = (
  overrides: Partial<Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs'>> = {},
): Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs'> => ({
  maxRetries: 2,
  retryBaseMs: 10,
  ...overrides,
});

/** Module-scope so both the PPA delivery-gate and retry-burst describe blocks below can share it - a forwarding-reaching handler wired with a real (mocked) `ppaClient`, JWS always valid. */
const buildForwardingHandler = (
  ppaClient: jest.Mocked<PpaClient>,
  kafka: MockKafka,
  logger: jest.Mocked<Logger>,
  ppaRetry = buildPpaRetryConfig(),
): MessageHandler => {
  const handler = createIngestionHandler({
    kafka,
    logger,
    keyStore: buildKeyStore(),
    secretStore: buildSecretStore(),
    piiRetry: buildPiiRetryConfig(),
    breaker: buildBreaker(),
    ppaClient,
    ppaRetry,
  });
  jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });
  return handler;
};

describe("createIngestionHandler - advances the offset unconditionally, logs distinctly per outcome (plan.md §5), except pii-secret-unavailable (plan.md §7.1 #1) and a forwarded record's own PPA delivery (plan.md §8)", () => {
  it('logs and advances for a forwarded record', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), 'ingestion');
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    verifySpy.mockRestore();
  });

  it('logs at error and advances for an unreadable record', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });

    await handler({ partition: 2, offset: '76316', key: null, value: null, headers: {}, timestamp: '1' });

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unreadable record'), undefined, 'ingestion');
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
  });

  it('logs at warn and advances for an FX-quote rejection - never silently identical to an ordinary skip', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const first = fxRejections[0];
    if (first === undefined) throw new Error('fixture is empty');

    await handler(toMessage(first.value.payload));

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('FX-quote rejected'), 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
  });

  it("logs at warn and advances for an unclassifiable outcome - covers this wrapper's own switch, since processRecord itself can never produce this reason today (ingestion.service.test.ts's own note on why)", async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const processRecordSpy = jest
      .spyOn(ingestionService, 'processRecord')
      .mockReturnValueOnce({ outcome: 'skipped', reason: 'unclassifiable' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('Unclassifiable'), 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
    processRecordSpy.mockRestore();
  });

  it.each([
    ['postQuotes', 'egress', 'egress'],
    ['putPartiesByTypeAndID', 'start', 'party-lookup'],
  ] as const)('logs at debug and advances for a %s/%s skip (reason: %s) - expected, never an error', async (operation, action, reason) => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });

    await handler(toMessage(findRecord(cases, operation, action)));

    expect(logger.debug).toHaveBeenCalledWith(expect.stringContaining(`Skipped (${reason})`), 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
  });

  it("never lets an exception escape - an advance failure is caught and logged, not thrown (the port's own contract)", async () => {
    const kafka: MockKafka = { advance: jest.fn().mockRejectedValue(new Error('broker unreachable')), pause: jest.fn(), resume: jest.fn() };
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });

    await expect(handler(toMessage(findRecord(cases, 'postQuotes', 'start')))).resolves.toBeUndefined();

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unhandled failure'), expect.any(Error), 'ingestion');
    verifySpy.mockRestore();
  });

  it('logs a SECURITY-marked error and advances for a missing signature (US-MLA-05 AC)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'missing-signature' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('SECURITY: missing FSPIOP-Signature'), undefined, 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('logs a SECURITY-marked error and advances for an invalid signature, carrying the reason (US-MLA-05 AC)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest
      .spyOn(jwsVerificationService, 'verifyJws')
      .mockReturnValueOnce({ outcome: 'invalid-signature', reason: 'signature does not match body/key' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    const [message] = logger.error.mock.calls[0] as [string];
    expect(message).toContain('SECURITY: invalid FSPIOP-Signature');
    expect(message).toContain('signature does not match body/key');
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('logs a plain (non-SECURITY) error and advances for a key-source outage - the distinction US-MLA-05 requires from a genuine signature failure', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest
      .spyOn(jwsVerificationService, 'verifyJws')
      .mockReturnValueOnce({ outcome: 'key-unavailable', reason: 'directory unreadable' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    const [message] = logger.error.mock.calls[0] as [string];
    expect(message).toContain('Public-key store unavailable');
    expect(message).not.toContain('SECURITY');
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('logs at error and advances for an incomplete envelope - a real stripped record, not a mocked outcome, since buildEnvelope is a real pure function', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });
    const record = findRecord(cases, 'postQuotes', 'start');
    const noDestination: AuditRecordBody = {
      ...record,
      content: { ...record.content, headers: { ...record.content.headers, 'fspiop-destination': undefined } },
    };

    await handler(toMessage(noDestination));

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Incomplete envelope'), undefined, 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('logs at error and advances for a schema-invalid envelope - the defensive backstop, forced via a spy since it is otherwise unreachable', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      piiRetry: buildPiiRetryConfig(),
      breaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });
    const validateSpy = jest
      .spyOn(envelopeSchemaValidatorService, 'validateEnvelopeSchema')
      .mockReturnValueOnce({ valid: false, errors: [] });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Envelope failed schema validation'), undefined, 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
    validateSpy.mockRestore();
  });
});

/**
 * `plan.md` §8's own checklist: "Offset advances only on HTTP 200. Nothing
 * else." Only `success` is exercised above (`buildPpaClient`'s own
 * default); this block is every other `PpaDeliveryResult` a forwarded
 * envelope's own `ppaClient.deliver` call can return. Retry, the 4xx-advance
 * exception, and the circuit breaker are separate, not-yet-built checklist
 * items - what this block pins is only what is built so far: every
 * non-success pauses the partition uniformly and never advances, per this
 * function's own module comment on why that uniformity is a deliberate,
 * temporary safety net rather than an oversight.
 */
describe('createIngestionHandler - the PPA delivery gate for a forwarded record (plan.md §8)', () => {
  afterEach(() => {
    jest.restoreAllMocks();
  });

  it('calls ppaClient.deliver with the constructed envelope and advances only on success', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaClient = buildPpaClient();
    const handler = buildForwardingHandler(ppaClient, kafka, logger);

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(ppaClient.deliver).toHaveBeenCalledWith(expect.objectContaining({ eventType: 'QUOTE' }));
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.pause).not.toHaveBeenCalled();
  });

  it.each([
    ['client-error', { outcome: 'client-error', status: 400, body: '{"error":"bad envelope"}' } as PpaDeliveryResult, 'HTTP 400'],
    ['server-error', { outcome: 'server-error', status: 503, body: '' } as PpaDeliveryResult, 'HTTP 503'],
    ['timeout', { outcome: 'timeout', timeoutMs: 2000 } as PpaDeliveryResult, '2000ms'],
    ['tls-handshake-failure', { outcome: 'tls-handshake-failure', reason: 'socket hang up' } as PpaDeliveryResult, 'socket hang up'],
    ['network-error', { outcome: 'network-error', reason: 'connect ECONNREFUSED' } as PpaDeliveryResult, 'connect ECONNREFUSED'],
  ] as const)(
    'on a %s delivery result: pauses the partition, never advances, and names the reason in the alert',
    async (_kind, result, expectedText) => {
      const kafka = buildKafka();
      const logger = buildLogger();
      const ppaClient = buildPpaClient(result);
      const handler = buildForwardingHandler(ppaClient, kafka, logger);

      await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

      expect(kafka.advance).not.toHaveBeenCalled();
      expect(kafka.pause).toHaveBeenCalledWith(2);
      const [message] = logger.error.mock.calls[0] as [string];
      expect(message).toContain(expectedText);
    },
  );
});

/**
 * `plan.md` §8's own checklist: "5xx / timeout / TLS-handshake failure ⇒
 * retry ×3, exponential backoff with genuinely random jitter, offset not
 * advancing" and "TLS handshake failure treated as transient... reason
 * preserved in the alert." `Math.random` pinned to 0 for the whole block -
 * same reasoning as the PII retry block below: it collapses the burst's
 * own backoff to nowhere near `reprobeIntervalMs`-scale gaps, so a single
 * `advanceTimersByTimeAsync(1)` flushes every attempt deterministically
 * (`retry-backoff.service.test.ts` is the jitter-genuinely-varies proof
 * itself, not this file's job to repeat).
 */
describe('createIngestionHandler - the PPA delivery retry burst for a transient result (plan.md §8)', () => {
  let randomSpy: jest.SpiedFunction<typeof Math.random>;

  beforeEach(() => {
    jest.useFakeTimers();
    randomSpy = jest.spyOn(Math, 'random').mockReturnValue(0);
  });

  afterEach(() => {
    jest.useRealTimers();
    randomSpy.mockRestore();
    jest.restoreAllMocks();
  });

  it('recovers mid-burst - advances normally once a retry succeeds, never pausing', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest
        .fn()
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'success' } satisfies PpaDeliveryResult),
    };
    const handler = buildForwardingHandler(ppaClient, kafka, logger);

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await jest.advanceTimersByTimeAsync(1);
    await settled;

    expect(ppaClient.deliver).toHaveBeenCalledTimes(2);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.pause).not.toHaveBeenCalled();
  });

  it('exhausts the burst after maxRetries attempts - pauses, never advances, having made exactly 1 + maxRetries delivery attempts', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaClient = buildPpaClient({ outcome: 'server-error', status: 503, body: '' });
    const handler = buildForwardingHandler(ppaClient, kafka, logger, buildPpaRetryConfig({ maxRetries: 2 }));

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await jest.advanceTimersByTimeAsync(1);
    await settled;

    expect(ppaClient.deliver).toHaveBeenCalledTimes(3); // 1 initial attempt + 2 retries
    expect(kafka.advance).not.toHaveBeenCalled();
    expect(kafka.pause).toHaveBeenCalledWith(2);
  });

  it('stops retrying the moment a retry itself turns permanent (client-error) - does not spend its remaining attempts on it', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest
        .fn()
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'client-error', status: 400, body: '' } satisfies PpaDeliveryResult),
    };
    const handler = buildForwardingHandler(ppaClient, kafka, logger, buildPpaRetryConfig({ maxRetries: 5 }));

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await jest.advanceTimersByTimeAsync(1);
    await settled;

    expect(ppaClient.deliver).toHaveBeenCalledTimes(2); // stopped the instant it turned permanent, not all 6 possible attempts
    expect(kafka.advance).not.toHaveBeenCalled();
    expect(kafka.pause).toHaveBeenCalledWith(2);
  });

  it('never retries a client-error from the first attempt - a single delivery call, immediate pause, no delay awaited', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaClient = buildPpaClient({ outcome: 'client-error', status: 400, body: '' });
    const handler = buildForwardingHandler(ppaClient, kafka, logger);

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(ppaClient.deliver).toHaveBeenCalledTimes(1);
    expect(kafka.advance).not.toHaveBeenCalled();
    expect(kafka.pause).toHaveBeenCalledWith(2);
  });

  it('treats a TLS-handshake failure as transient, retrying it exactly like a 5xx - the exhaustion alert still names the handshake, never flattened to a generic 5xx message (R-22)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaClient = buildPpaClient({ outcome: 'tls-handshake-failure', reason: 'socket hang up' });
    const handler = buildForwardingHandler(ppaClient, kafka, logger, buildPpaRetryConfig({ maxRetries: 2 }));

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await jest.advanceTimersByTimeAsync(1);
    await settled;

    expect(ppaClient.deliver).toHaveBeenCalledTimes(3);
    expect(kafka.advance).not.toHaveBeenCalled();
    const [message] = logger.error.mock.calls[0] as [string];
    expect(message).toContain('TLS handshake failed');
    expect(message).toContain('socket hang up');
    expect(message).not.toMatch(/HTTP \d/);
  });
});

/**
 * `plan.md` §7.1 #1 (gate item #1, `continue - before phase 5.md` §2):
 * COMESA's fail-mode answer reclassifies `pii-secret-unavailable` from
 * permanent (skip once) to transient (retry, park, feed a breaker). Every
 * test here uses fake timers - the retry/backoff/reprobe delays are real
 * `setTimeout` calls in the implementation, and asserting the actual
 * sequencing (not just the eventual outcome) is the point, per
 * engineering-rules.md §7's "write a test that actually samples multiple
 * retry delays" standard applied to the *scheduling*, not just the jitter
 * value itself (see `retry-backoff.service.test.ts` for that).
 */
describe('createIngestionHandler - PII secret retry, park, and circuit breaker (plan.md §7.1 #1)', () => {
  /** A secret store whose answer changes after `failCount` calls - the shape a real reload mechanism (item #2, still open) would eventually produce, and the only way to unit-test recovery given `FilePiiSecretClient` itself never changes its answer without a restart. */
  const flakySecretStore = (failCount: number): jest.Mocked<PiiSecretStore> => {
    let calls = 0;
    const unavailable: PiiSecretLookupResult = { outcome: 'unavailable', reason: 'secret file unreadable' };
    const available: PiiSecretLookupResult = { outcome: 'available', secret: Buffer.from('test-secret') };
    return { getSecret: jest.fn(() => (calls++ < failCount ? unavailable : available)) };
  };

  const alwaysUnavailable = (): jest.Mocked<PiiSecretStore> => ({
    getSecret: jest.fn().mockReturnValue({ outcome: 'unavailable', reason: 'secret file unreadable' } as PiiSecretLookupResult),
  });

  /**
   * `Math.random` pinned to 0 for this whole block: `computeBackoffMs`'s
   * genuine randomness is `retry-backoff.service.test.ts`'s own job to
   * prove (engineering-rules.md §7's "sample multiple retry delays"
   * standard). Here it would make the burst's own delay length
   * non-deterministic *relative to* `reprobeIntervalMs`, which these tests
   * need to advance past precisely and independently - an un-pinned delay
   * can (rarely, but really) land close enough to a reprobe boundary that a
   * single `advanceTimersByTimeAsync` call ambiguously crosses both. Pinned
   * to 0, the burst's own delays collapse to (near-)instant, and each
   * `advanceTimersByTimeAsync(config.reprobeIntervalMs)` call below advances
   * across exactly one reprobe tick, never zero or two.
   */
  let randomSpy: jest.SpiedFunction<typeof Math.random>;

  beforeEach(() => {
    jest.useFakeTimers();
    randomSpy = jest.spyOn(Math, 'random').mockReturnValue(0);
  });

  afterEach(() => {
    jest.useRealTimers();
    randomSpy.mockRestore();
  });

  /** Flushes the (now near-instant, pinned-random) initial retry burst without touching the reprobe interval's own timers. */
  const flushBurst = async (): Promise<void> => {
    await jest.advanceTimersByTimeAsync(1);
  };

  it('recovers mid-burst - forwards and advances normally, no parking', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const breaker = buildBreaker();
    const config = buildPiiRetryConfig();
    // First call (the initial attempt) unavailable; every retry attempt onward available.
    const secretStore = flakySecretStore(1);
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore,
      piiRetry: config,
      breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), 'ingestion');
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.pause).not.toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('parks after exhausting the retry burst - pauses the partition, does not advance', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const breaker = buildBreaker(5);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 5 });
    const secretStore = alwaysUnavailable();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore,
      piiRetry: config,
      breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    expect(kafka.pause).toHaveBeenCalledWith(2);
    expect(kafka.advance).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('parking event, pausing partition 2'), undefined, 'ingestion');
    // Below the threshold (5) after just the burst's own single count - no trip yet.
    expect(logger.error).not.toHaveBeenCalledWith(expect.stringContaining('Circuit breaker tripped'), undefined, 'ingestion');
    verifySpy.mockRestore();
  });

  it('trips the breaker exactly once, at the configured threshold, and never re-logs the trip on later failures', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const breaker = buildBreaker(1);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 1, reprobeIntervalMs: 20 });
    const secretStore = alwaysUnavailable();
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore,
      piiRetry: config,
      breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining('Circuit breaker tripped: 1 consecutive PII secret failures'),
      undefined,
      'ingestion',
    );
    const tripCallsAfterBurst = logger.error.mock.calls.filter((call) => String(call[0]).includes('Circuit breaker tripped')).length;
    expect(tripCallsAfterBurst).toBe(1);

    // Two more failed reprobes - still tripped, but the trip message must not repeat.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs * 2);
    const tripCallsAfterReprobes = logger.error.mock.calls.filter((call) => String(call[0]).includes('Circuit breaker tripped')).length;
    expect(tripCallsAfterReprobes).toBe(1);
    verifySpy.mockRestore();
  });

  it('a parked event recovers on a later reprobe - advances its own offset, resumes the partition, resets the breaker', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const breaker = buildBreaker(1);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 1, reprobeIntervalMs: 20 });
    // Unavailable for the initial attempt + both burst retries (3 calls), available from the first reprobe onward.
    const secretStore = flakySecretStore(3);
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore,
      piiRetry: config,
      breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled; // parked - the handler's own promise has resolved without advancing
    expect(kafka.advance).not.toHaveBeenCalled();

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);

    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('PII secret store recovered'), 'ingestion');
    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), 'ingestion');
    verifySpy.mockRestore();
  });

  it('does not resume on a recovered reprobe whose own offset-advance call fails - retries the commit on the next tick instead', async () => {
    const kafka = buildKafka();
    kafka.advance.mockRejectedValueOnce(new Error('broker unreachable')).mockResolvedValue(undefined);
    const logger = buildLogger();
    const breaker = buildBreaker(5);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 5, reprobeIntervalMs: 20 });
    const secretStore = flakySecretStore(3);
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore,
      piiRetry: config,
      breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    // First reprobe: tokenization recovers, but the commit itself fails.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining('Failed to advance offset for a recovered parked event'),
      expect.any(Error),
      'ingestion',
    );
    expect(kafka.resume).not.toHaveBeenCalled();

    // Second reprobe: commit now succeeds.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    verifySpy.mockRestore();
  });

  it('an unhandled exception inside a reprobe is caught, logged, and does not stop the retry loop', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const breaker = buildBreaker(5);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 5, reprobeIntervalMs: 20 });
    // Unavailable for the burst's 3 calls (initial + 2 retries); available from
    // the first *tokenizeBody-reaching* call after that. The thrown-JWS
    // reprobe below never reaches tokenizeBody at all, so it does not
    // consume one of these 3 - the count lines up with the burst alone.
    const secretStore = flakySecretStore(3);
    const handler = createIngestionHandler({
      kafka,
      logger,
      keyStore: buildKeyStore(),
      secretStore,
      piiRetry: config,
      breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
    });
    const verifySpy = jest
      .spyOn(jwsVerificationService, 'verifyJws')
      .mockReturnValueOnce({ outcome: 'valid' }) // initial attempt
      .mockReturnValueOnce({ outcome: 'valid' }) // burst retry 1
      .mockReturnValueOnce({ outcome: 'valid' }) // burst retry 2 -> parks
      .mockImplementationOnce(() => {
        throw new Error('boom');
      }) // first reprobe throws before ever reaching tokenizeBody
      .mockReturnValue({ outcome: 'valid' }); // every reprobe after that behaves normally

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining('Unhandled failure reprobing a parked event'),
      expect.any(Error),
      'ingestion',
    );
    expect(kafka.resume).not.toHaveBeenCalled();

    // The loop kept going past the thrown reprobe and eventually recovers.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(kafka.resume).toHaveBeenCalledWith(2);
    verifySpy.mockRestore();
  });
});
