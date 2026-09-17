// SPDX-License-Identifier: Apache-2.0
import { CircuitBreaker } from '../src/services/circuit-breaker.service';
import { createIngestionHandler } from '../src/services/ingestion-consumer.service';
import * as envelopeSchemaValidatorService from '../src/services/envelope-schema-validator.service';
import * as ingestionService from '../src/services/ingestion.service';
import * as jwsVerificationService from '../src/services/jws-verification.service';
import { ParkRegistry } from '../src/services/park-registry.service';
import { PpaCircuitBreaker } from '../src/services/ppa-circuit-breaker.service';
import type { Alert } from '../src/interfaces/alert.interface';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { Configuration } from '../src/interfaces/config.interface';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../src/interfaces/kafka.interface';
import type { PublicKeyStore } from '../src/interfaces/jws.interface';
import type { Logger } from '../src/interfaces/logger.interface';
import type { Metrics } from '../src/interfaces/metrics.interface';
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
  // qa-review-findings.md F-08: a fresh mock per message, so a test asserting
  // it was called during one record's retry burst is never polluted by
  // another record's own heartbeat calls.
  heartbeat: jest.fn().mockResolvedValue(undefined),
});

type MockKafka = jest.Mocked<Pick<KafkaConnection, 'advance' | 'pause' | 'resume'>>;

const buildKafka = (): MockKafka => ({
  advance: jest.fn().mockResolvedValue(undefined),
  pause: jest.fn(),
  resume: jest.fn(),
});
const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });
const buildMetrics = (): jest.Mocked<Metrics> => ({
  incrementSkip: jest.fn(),
  incrementRejection: jest.fn(),
  incrementTokenizationFailure: jest.fn(),
  incrementKeyStoreUnavailable: jest.fn(),
  incrementForwarded: jest.fn(),
  incrementDeliveryOutcome: jest.fn(),
  setPiiBreakerState: jest.fn(),
  setJwsBreakerState: jest.fn(),
  setJwsValidationBypassed: jest.fn(),
  setPpaMtlsBypassed: jest.fn(),
  setPpaBreakerState: jest.fn(),
  setPartitionPaused: jest.fn(),
  setParkAgeSeconds: jest.fn(),
  clearParkAgeSeconds: jest.fn(),
  setConsumerLag: jest.fn(),
  observeAckLatencyMs: jest.fn(),
  incrementAlert: jest.fn(),
  render: jest.fn(),
});
/** Phase 6's fourth checklist item (`plan.md` §9) - the `Alert` port fake, same role as `buildLogger`/`buildMetrics` above; real sink behaviour (the metrics counter, the optional webhook) is `alert.client.test.ts`'s own job. */
const buildAlert = (): jest.Mocked<Alert> => ({
  raiseSecurityAlert: jest.fn(),
  raiseRejectionAlert: jest.fn(),
  raiseRetryExhaustionAlert: jest.fn(),
  raiseBreakerTripAlert: jest.fn(),
  raiseTokenizationFailureAlert: jest.fn(),
  raiseKeyStoreUnavailableAlert: jest.fn(),
  raiseParkStalledAlert: jest.fn(),
});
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
/**
 * Same role again, for the PPA delivery port - real HTTP classification is
 * `ppa.client.test.ts`'s job. Defaults to `success` so every test that does
 * not itself exercise `plan.md` §8's offset-gate keeps its pre-Phase-5
 * "reaches forwarded, advances" shape unchanged. `probeReady` defaults to
 * `true` (qa-review-findings.md F-05) - most callers never trip the breaker
 * at all, so it is never even consulted; tests that specifically exercise
 * the tripped-breaker probe gate build their own `PpaClient` literal instead
 * of this helper, the same way a specific `deliver` sequence already does.
 */
const buildPpaClient = (result: PpaDeliveryResult = { outcome: 'success' }, probeResult = true): jest.Mocked<PpaClient> => ({
  deliver: jest.fn().mockResolvedValue(result),
  probeReady: jest.fn().mockResolvedValue(probeResult),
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

const buildBreaker = (threshold = 5): CircuitBreaker => new CircuitBreaker(threshold);

/** Same role as `buildPiiRetryConfig` above, for the DFSP public-key store's own retry burst and reprobe interval (qa-review-findings.md F-01). */
const buildJwsRetryConfig = (
  overrides: Partial<Pick<Configuration['jws'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'>> = {},
): Pick<Configuration['jws'], 'maxRetries' | 'retryBaseMs' | 'circuitBreakerThreshold' | 'reprobeIntervalMs'> => ({
  maxRetries: 2,
  retryBaseMs: 10,
  circuitBreakerThreshold: 5,
  reprobeIntervalMs: 20,
  ...overrides,
});

/** Same role as `buildBreaker` above, for the JWS key-store's own process-wide breaker (qa-review-findings.md F-01) - a genuinely independent instance from the PII secret's own. */
const buildJwsBreaker = (threshold = 5): CircuitBreaker => new CircuitBreaker(threshold);

/** Same role as `buildPiiRetryConfig` above, for the PPA delivery retry burst (`runPpaRetryBurst`) and reprobe interval (`parkAndReprobePpa`, `plan.md` §8) - small, fast values so a test that exhausts the burst or advances past a reprobe does not actually wait out real timing. */
const buildPpaRetryConfig = (
  overrides: Partial<Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'>> = {},
): Pick<Configuration['ppa'], 'maxRetries' | 'retryBaseMs' | 'reprobeIntervalMs'> => ({
  maxRetries: 2,
  retryBaseMs: 10,
  reprobeIntervalMs: 20,
  ...overrides,
});

/** Same role as `buildBreaker` above, for the per-partition PPA breaker (`plan.md` §8). */
const buildPpaBreaker = (threshold = 5): PpaCircuitBreaker => new PpaCircuitBreaker(threshold);
/** Fresh per handler, exactly like the breakers above - a shared registry across tests would leak a "still parked" entry from one test's own partition 2 into the next. */
const buildParkRegistry = (): ParkRegistry => new ParkRegistry();

/** Module-scope so every describe block below can share it - a forwarding-reaching handler wired with a real (mocked) `ppaClient`, JWS always valid. */
const buildForwardingHandler = (
  ppaClient: jest.Mocked<PpaClient>,
  kafka: MockKafka,
  logger: jest.Mocked<Logger>,
  ppaRetry = buildPpaRetryConfig(),
  ppaBreaker = buildPpaBreaker(),
  metrics: jest.Mocked<Metrics> = buildMetrics(),
  alert: jest.Mocked<Alert> = buildAlert(),
): MessageHandler => {
  const handler = createIngestionHandler({
    kafka,
    logger,
    metrics,
    alert,
    keyStore: buildKeyStore(),
    secretStore: buildSecretStore(),
    jwsRetry: buildJwsRetryConfig(),
    jwsBreaker: buildJwsBreaker(),
    jwsValidationDisabled: false,
    piiRetry: buildPiiRetryConfig(),
    piiBreaker: buildBreaker(),
    ppaClient,
    ppaRetry,
    ppaBreaker,
    parkRegistry: buildParkRegistry(),
  });
  jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });
  return handler;
};

describe("createIngestionHandler - advances the offset unconditionally, logs distinctly per outcome (plan.md §5), except pii-secret-unavailable/key-source-unavailable (qa-review-findings.md F-01) and a forwarded record's own PPA delivery (plan.md §8)", () => {
  it('logs and advances for a forwarded record', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    // Phase 6 (`plan.md` §9): `correlationId` and `eventType` are their own
    // structured fields on this line, not interpolated into the message.
    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.ppa-delivery',
    });
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    verifySpy.mockRestore();
  });

  it('logs at error and advances for an unreadable record', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });

    await handler({ partition: 2, offset: '76316', key: null, value: null, headers: {}, timestamp: '1', heartbeat: jest.fn() });

    // No `eventType` here, deliberately: parsing failed before classification ever ran.
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unreadable record'), undefined, {
      correlationId: expect.any(String),
      serviceOperation: 'ingestion.classification',
    });
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
  });

  it('logs at warn and advances for an FX-quote rejection - never silently identical to an ordinary skip', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const first = fxRejections[0];
    if (first === undefined) throw new Error('fixture is empty');

    await handler(toMessage(first.value.payload));

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('FX-quote rejected'), {
      correlationId: expect.any(String),
      serviceOperation: 'ingestion.classification',
    });
    expect(kafka.advance).toHaveBeenCalled();
  });

  it("logs at warn and advances for an unclassifiable outcome - covers this wrapper's own switch, since processRecord itself can never produce this reason today (ingestion.service.test.ts's own note on why)", async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const processRecordSpy = jest
      .spyOn(ingestionService, 'processRecord')
      .mockReturnValueOnce({ outcome: 'skipped', reason: 'unclassifiable' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('Unclassifiable'), {
      correlationId: expect.any(String),
      serviceOperation: 'ingestion.classification',
    });
    expect(kafka.advance).toHaveBeenCalled();
    processRecordSpy.mockRestore();
  });

  it.each([
    ['postQuotes', 'egress', 'egress'],
    ['putPartiesByTypeAndID', 'start', 'party-lookup'],
  ] as const)(
    'logs at debug and advances for a %s/%s skip (reason: %s) - expected, never an error, never alerted (engineering-rules.md §9: structural skips do not alert)',
    async (operation, action, reason) => {
      const kafka = buildKafka();
      const logger = buildLogger();
      const alert = buildAlert();
      const handler = createIngestionHandler({
        kafka,
        logger,
        metrics: buildMetrics(),
        alert,
        keyStore: buildKeyStore(),
        secretStore: buildSecretStore(),
        jwsRetry: buildJwsRetryConfig(),
        jwsBreaker: buildJwsBreaker(),
        jwsValidationDisabled: false,
        piiRetry: buildPiiRetryConfig(),
        piiBreaker: buildBreaker(),
        ppaClient: buildPpaClient(),
        ppaRetry: buildPpaRetryConfig(),
        ppaBreaker: buildPpaBreaker(),
        parkRegistry: buildParkRegistry(),
      });

      await handler(toMessage(findRecord(cases, operation, action)));

      expect(logger.debug).toHaveBeenCalledWith(expect.stringContaining(`Skipped (${reason})`), {
        correlationId: expect.any(String),
        serviceOperation: 'ingestion.classification',
      });
      expect(kafka.advance).toHaveBeenCalled();
      expect(alert.raiseSecurityAlert).not.toHaveBeenCalled();
      expect(alert.raiseRejectionAlert).not.toHaveBeenCalled();
      expect(alert.raiseRetryExhaustionAlert).not.toHaveBeenCalled();
      expect(alert.raiseBreakerTripAlert).not.toHaveBeenCalled();
      expect(alert.raiseTokenizationFailureAlert).not.toHaveBeenCalled();
    },
  );

  it("never lets an exception escape - an advance failure is caught and logged, not thrown (the port's own contract)", async () => {
    const kafka: MockKafka = { advance: jest.fn().mockRejectedValue(new Error('broker unreachable')), pause: jest.fn(), resume: jest.fn() };
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });

    await expect(handler(toMessage(findRecord(cases, 'postQuotes', 'start')))).resolves.toBeUndefined();

    // correlationId is still attached (hoisted above the try/catch) even though the
    // failure is a broker problem, not a record problem - no eventType, deliberately.
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unhandled failure'), expect.any(Error), {
      correlationId: expect.any(String),
      serviceOperation: 'ingestion.unhandled',
    });
    verifySpy.mockRestore();
  });

  it('logs a SECURITY-marked error, raises a security alert, and advances for a missing signature (US-MLA-05 AC; plan.md §9 checklist item 4)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'missing-signature' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    // eventType IS known here (classification already succeeded by the time
    // JWS runs) - the exact gap this phase's own envelope-pipeline fix closed.
    const context = { correlationId: expect.any(String) as string, eventType: 'QUOTE', serviceOperation: 'ingestion.jws' };
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('SECURITY: missing FSPIOP-Signature'), undefined, context);
    expect(alert.raiseSecurityAlert).toHaveBeenCalledWith(expect.stringContaining('SECURITY: missing FSPIOP-Signature'), context);
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('logs a SECURITY-marked error, raises a security alert, and advances for an invalid signature, carrying the reason (US-MLA-05 AC; plan.md §9 checklist item 4)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest
      .spyOn(jwsVerificationService, 'verifyJws')
      .mockReturnValueOnce({ outcome: 'invalid-signature', reason: 'signature does not match body/key' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    const [message] = logger.error.mock.calls[0] as [string];
    expect(message).toContain('SECURITY: invalid FSPIOP-Signature');
    expect(message).toContain('signature does not match body/key');
    expect(alert.raiseSecurityAlert).toHaveBeenCalledWith(message, expect.objectContaining({ serviceOperation: 'ingestion.jws' }));
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('logs at error and advances for an incomplete envelope - a real stripped record, not a mocked outcome, since buildEnvelope is a real pure function', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });
    const record = findRecord(cases, 'postQuotes', 'start');
    const noDestination: AuditRecordBody = {
      ...record,
      content: { ...record.content, headers: { ...record.content.headers, 'fspiop-destination': undefined } },
    };

    await handler(toMessage(noDestination));

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Incomplete envelope'), undefined, {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.envelope',
    });
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('logs at error and advances for a schema-invalid envelope - the defensive backstop, forced via a spy since it is otherwise unreachable', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });
    const validateSpy = jest
      .spyOn(envelopeSchemaValidatorService, 'validateEnvelopeSchema')
      .mockReturnValueOnce({ valid: false, errors: [] });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Envelope failed schema validation'), undefined, {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.envelope',
    });
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
    validateSpy.mockRestore();
  });
});

/**
 * `plan.md` §8's own checklist: "Offset advances only on HTTP 200. Nothing
 * else" plus its own three-way classification of what a forwarded
 * envelope's `ppaClient.deliver` call can return - `success` (advances,
 * covered by the first test below), `client-error` (permanent - logs the
 * full envelope and advances immediately, its own dedicated test), and the
 * four transient outcomes (retried first, `ppa-retry-burst.service.test.ts`
 * -style coverage lives in the next describe block below; what this
 * `it.each` pins is only that each one still reaches the park/pause path
 * for a `ppaRetry.maxRetries` of 0 - i.e. no retries taken - so the
 * park-time alert's own per-outcome wording is exercised without this
 * block having to also re-prove the retry burst itself).
 */
describe('createIngestionHandler - the PPA delivery gate for a forwarded record (plan.md §8)', () => {
  // Fake, never advanced: the it.each below parks an event, which schedules
  // a real reprobe `setTimeout` this block's own assertions never need to
  // fire - faking it keeps that timer inert instead of a real one racing
  // Jest's own teardown in the background (`--forceExit` would mask it, not
  // prevent it firing).
  beforeEach(() => {
    jest.useFakeTimers();
  });

  afterEach(() => {
    jest.useRealTimers();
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

  it('on a client-error (4xx): logs the full envelope, raises a rejection alert without the full envelope, advances immediately, never pauses or retries (US-MLA-07 AC; plan.md §9 checklist item 4)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const result: PpaDeliveryResult = { outcome: 'client-error', status: 400, body: '{"error":"bad envelope"}' };
    const ppaClient = buildPpaClient(result);
    const handler = buildForwardingHandler(ppaClient, kafka, logger, undefined, undefined, undefined, alert);

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(ppaClient.deliver).toHaveBeenCalledTimes(1);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.pause).not.toHaveBeenCalled();
    const [message] = logger.error.mock.calls[0] as [string];
    expect(message).toContain('HTTP 400');
    expect(message).toContain('permanent, advancing');
    // "the full envelope" (US-MLA-07's own AC wording) - not just its id/eventType: the
    // serialized envelope's own body, distinct from anything a summary log line would include.
    expect(message).toContain('"eventType":"QUOTE"');
    expect(message).toContain('"body":{');
    // N7 / this codebase's own extension of it to the alert sink (`logPpaPermanentRejection`'s
    // comment): the alert carries the identifying fields only, never the full serialized envelope
    // the log line above carries.
    expect(alert.raiseRejectionAlert).toHaveBeenCalledTimes(1);
    const [alertMessage, alertContext] = alert.raiseRejectionAlert.mock.calls[0] as [string, unknown];
    expect(alertMessage).toContain('HTTP 400');
    expect(alertMessage).not.toContain('"body":{');
    expect(alertContext).toEqual({
      correlationId: expect.any(String) as string,
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.ppa-delivery',
    });
  });

  it.each([
    ['server-error', { outcome: 'server-error', status: 503, body: '' } as PpaDeliveryResult, 'HTTP 503'],
    ['timeout', { outcome: 'timeout', timeoutMs: 2000 } as PpaDeliveryResult, '2000ms'],
    ['tls-handshake-failure', { outcome: 'tls-handshake-failure', reason: 'socket hang up' } as PpaDeliveryResult, 'socket hang up'],
    ['network-error', { outcome: 'network-error', reason: 'connect ECONNREFUSED' } as PpaDeliveryResult, 'connect ECONNREFUSED'],
  ] as const)(
    'on a %s delivery result: parks the event, pauses the partition, never advances, and raises a retry-exhaustion alert naming the reason (plan.md §9 checklist item 4)',
    async (_kind, result, expectedText) => {
      const kafka = buildKafka();
      const logger = buildLogger();
      const alert = buildAlert();
      const ppaClient = buildPpaClient(result);
      const handler = buildForwardingHandler(ppaClient, kafka, logger, buildPpaRetryConfig({ maxRetries: 0 }), undefined, undefined, alert);

      await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

      expect(kafka.advance).not.toHaveBeenCalled();
      expect(kafka.pause).toHaveBeenCalledWith(2);
      const [message] = logger.error.mock.calls[0] as [string];
      expect(message).toContain(expectedText);
      expect(message).toContain('parking event');
      expect(alert.raiseRetryExhaustionAlert).toHaveBeenCalledWith(
        message,
        expect.objectContaining({ serviceOperation: 'ingestion.ppa-delivery' }),
      );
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
      // Never parks in this test - the breaker's probe gate (qa-review-findings.md F-05) never engages, so this is never called.
      probeReady: jest.fn(),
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

  it("heartbeats kafkajs mid-burst rather than relying solely on the F-07 session-timeout margin (qa-review-findings.md F-08) - once per retry, after that retry's own backoff delay", async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaClient = buildPpaClient({ outcome: 'server-error', status: 503, body: '' });
    const handler = buildForwardingHandler(ppaClient, kafka, logger, buildPpaRetryConfig({ maxRetries: 2 }));
    const message = toMessage(findRecord(cases, 'postQuotes', 'start'));

    const settled = handler(message);
    await jest.advanceTimersByTimeAsync(1);
    await settled;

    expect(message.heartbeat).toHaveBeenCalledTimes(2); // one per retry - never on the initial, un-retried attempt
  });

  it('stops retrying the moment a retry itself turns permanent (client-error) - does not spend its remaining attempts on it, and advances rather than pausing (US-MLA-07 AC)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest
        .fn()
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'client-error', status: 400, body: '' } satisfies PpaDeliveryResult),
      // Never parks in this test - the breaker's probe gate (qa-review-findings.md F-05) never engages, so this is never called.
      probeReady: jest.fn(),
    };
    const handler = buildForwardingHandler(ppaClient, kafka, logger, buildPpaRetryConfig({ maxRetries: 5 }));

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await jest.advanceTimersByTimeAsync(1);
    await settled;

    expect(ppaClient.deliver).toHaveBeenCalledTimes(2); // stopped the instant it turned permanent, not all 6 possible attempts
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.pause).not.toHaveBeenCalled();
  });

  it('never retries a client-error from the first attempt - a single delivery call, immediate advance, no delay awaited', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaClient = buildPpaClient({ outcome: 'client-error', status: 400, body: '' });
    const handler = buildForwardingHandler(ppaClient, kafka, logger);

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(ppaClient.deliver).toHaveBeenCalledTimes(1);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.pause).not.toHaveBeenCalled();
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
 * qa-review-findings.md F-01: a DFSP public-key store outage was previously
 * a permanent per-event rejection (discarding every event it touched, no
 * alert); it is now transient (retry, park, feed a breaker), mirroring the
 * PII secret's own already-established handling exactly - this block mirrors
 * `describe('createIngestionHandler - PII secret retry, park, and circuit
 * breaker ...')` below almost line for line, using the same fake-timer/
 * pinned-jitter discipline for the same reason.
 *
 * **Simulates the outage by spying on `verifyJws` directly**, not by
 * driving `PublicKeyStore.getKey` through real crypto - the same technique
 * this file's own single-shot JWS tests already use above (`verifyJws`
 * returning `missing-signature`/`invalid-signature`/`key-unavailable` via
 * `mockReturnValueOnce`), extended here to a counter-based sequence so it
 * can flip from `key-unavailable` to `valid` mid-test the same way
 * `flakySecretStore` flips the PII secret's own answer.
 */
describe('createIngestionHandler - DFSP public-key store retry, park, and circuit breaker (qa-review-findings.md F-01)', () => {
  const flakyVerifyJws = (failCount: number): jest.SpiedFunction<typeof jwsVerificationService.verifyJws> => {
    let calls = 0;
    return jest
      .spyOn(jwsVerificationService, 'verifyJws')
      .mockImplementation(() =>
        calls++ < failCount ? { outcome: 'key-unavailable', reason: 'directory unreadable' } : { outcome: 'valid' },
      );
  };

  const alwaysKeyUnavailable = (): jest.SpiedFunction<typeof jwsVerificationService.verifyJws> =>
    jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'key-unavailable', reason: 'directory unreadable' });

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

  const flushBurst = async (): Promise<void> => {
    await jest.advanceTimersByTimeAsync(1);
  };

  it('logs a plain (non-SECURITY) error and raises no security alert while retrying - the distinction US-MLA-05 requires from a genuine signature failure', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const config = buildJwsRetryConfig({ circuitBreakerThreshold: 5 });
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: config,
      jwsBreaker: buildBreaker(5),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    alwaysKeyUnavailable();

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    // The per-attempt signal is an alert, not a log line (mirroring the PII
    // secret's own `raiseTokenizationFailureAlert` cadence) - the first
    // `logger.error` line is the park itself, once the burst exhausts.
    const [message] = logger.error.mock.calls[0] as [string];
    expect(message).toContain('DFSP public-key store still unavailable');
    expect(message).not.toContain('SECURITY');
    expect(alert.raiseSecurityAlert).not.toHaveBeenCalled();
    expect(alert.raiseKeyStoreUnavailableAlert).toHaveBeenCalledWith(
      expect.stringContaining('DFSP public-key store unavailable'),
      expect.objectContaining({ serviceOperation: 'ingestion.jws' }),
    );
    expect(kafka.advance).not.toHaveBeenCalled();
  });

  it('recovers mid-burst - forwards and advances normally, no parking', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const jwsBreaker = buildBreaker();
    const config = buildJwsRetryConfig();
    // First call (the initial attempt) unavailable; every retry attempt onward valid.
    flakyVerifyJws(1);
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: config,
      jwsBreaker,
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.ppa-delivery',
    });
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.pause).not.toHaveBeenCalled();
  });

  it('parks after exhausting the retry burst - pauses the partition, does not advance, raises a retry-exhaustion alert', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const jwsBreaker = buildBreaker(5);
    const config = buildJwsRetryConfig({ circuitBreakerThreshold: 5 });
    alwaysKeyUnavailable();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: config,
      jwsBreaker,
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    const jwsContext = { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.jws' };
    expect(kafka.pause).toHaveBeenCalledWith(2);
    expect(kafka.advance).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('parking event, pausing partition 2'), undefined, jwsContext);
    expect(alert.raiseRetryExhaustionAlert).toHaveBeenCalledWith(expect.stringContaining('parking event, pausing partition 2'), jwsContext);
    // Below the threshold (5) after just the burst's own single count - no trip yet.
    expect(logger.error).not.toHaveBeenCalledWith(expect.stringContaining('Circuit breaker tripped'), undefined, jwsContext);
    expect(alert.raiseBreakerTripAlert).not.toHaveBeenCalled();
  });

  it('trips the breaker exactly once, at the configured threshold, raises exactly one breaker-trip alert, and never re-raises on later failures - independently of the PII breaker', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const jwsBreaker = buildBreaker(1);
    const piiBreaker = buildBreaker(5);
    const config = buildJwsRetryConfig({ circuitBreakerThreshold: 1, reprobeIntervalMs: 20 });
    alwaysKeyUnavailable();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: config,
      jwsBreaker,
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    const tripContext = { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.jws' };
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining('Circuit breaker tripped: 1 consecutive DFSP public-key store failures'),
      undefined,
      tripContext,
    );
    expect(alert.raiseBreakerTripAlert).toHaveBeenCalledWith(
      expect.stringContaining('Circuit breaker tripped: 1 consecutive DFSP public-key store failures'),
      tripContext,
    );
    const tripCallsAfterBurst = logger.error.mock.calls.filter((call) => String(call[0]).includes('Circuit breaker tripped')).length;
    expect(tripCallsAfterBurst).toBe(1);
    expect(alert.raiseBreakerTripAlert).toHaveBeenCalledTimes(1);

    // Two more failed reprobes - still tripped, but the trip message must not repeat.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs * 2);
    const tripCallsAfterReprobes = logger.error.mock.calls.filter((call) => String(call[0]).includes('Circuit breaker tripped')).length;
    expect(tripCallsAfterReprobes).toBe(1);
    expect(alert.raiseBreakerTripAlert).toHaveBeenCalledTimes(1);
  });

  it('re-arms the next reprobe tick from a `finally` block even when the tick itself throws and the logger it reports through also throws (qa-review-findings.md F-10)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const config = buildJwsRetryConfig({ circuitBreakerThreshold: 5, reprobeIntervalMs: 20 });
    const parkRegistry = buildParkRegistry();
    let calls = 0;
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockImplementation(() => {
      calls += 1;
      // Initial attempt + 2 burst retries (3 calls) park the event; the
      // first reprobe tick (the 4th call) is a genuine escaped exception,
      // not a `key-unavailable` outcome - the exact escape hatch this fix
      // closes, not the ordinary "still unavailable" path.
      if (calls === 4) throw new Error('boom');
      return { outcome: 'key-unavailable', reason: 'directory unreadable' };
    });
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: config,
      jwsBreaker: buildBreaker(5),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry,
    });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;
    expect(calls).toBe(3);

    // The reprobe's own `catch` also throws while trying to log the failure
    // - the empty inner `catch` ("nothing left to log with") must swallow
    // this without skipping the `finally`'s re-arm.
    logger.error.mockImplementationOnce(() => {
      throw new Error('logger transport broken');
    });

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs); // tick 1: call 4, throws; logger.error also throws.
    expect(calls).toBe(4);

    // Despite both throws, the loop re-armed: a further interval produces
    // another attempt, proving the chain did not die silently.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs); // tick 2: call 5.
    expect(calls).toBe(5);

    verifySpy.mockRestore();
  });

  it('parkRegistry tracks the park end-to-end - registered on park, ticked on every reprobe, deregistered on recovery, and its retrigger closure genuinely re-invokes the loop (qa-review-findings.md F-10)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const config = buildJwsRetryConfig({ circuitBreakerThreshold: 5, reprobeIntervalMs: 20 });
    const parkRegistry = buildParkRegistry();
    const ppaClient = buildPpaClient({ outcome: 'success' });
    // Unavailable for the initial attempt + both burst retries, valid from the first reprobe onward.
    flakyVerifyJws(3);
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: config,
      jwsBreaker: buildBreaker(5),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient,
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry,
    });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    const [parked] = parkRegistry.snapshot();
    expect(parked).toMatchObject({ partition: 2, kind: 'jws' });

    // Simulating exactly what `park-watchdog.service.ts` does on a stale
    // tick - `retrigger` reaches into the real, still-parked reprobe loop
    // and genuinely re-invokes it, recovering the record immediately rather
    // than waiting out `reprobeIntervalMs`.
    parkRegistry.retrigger(2);
    await jest.advanceTimersByTimeAsync(1);

    expect(ppaClient.deliver).toHaveBeenCalledTimes(1);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    expect(parkRegistry.snapshot()).toHaveLength(0);
  });

  it('a parked event recovers on a later reprobe - advances its own offset, resumes the partition, resets the breaker, and still owes PPA a real delivery', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    const jwsBreaker = buildBreaker(1);
    const config = buildJwsRetryConfig({ circuitBreakerThreshold: 1, reprobeIntervalMs: 20 });
    const ppaClient = buildPpaClient({ outcome: 'success' });
    // Unavailable for the initial attempt + both burst retries (3 calls), valid from the first reprobe onward.
    flakyVerifyJws(3);
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics,
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: config,
      jwsBreaker,
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient,
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;
    expect(kafka.advance).not.toHaveBeenCalled();
    expect(ppaClient.deliver).not.toHaveBeenCalled(); // still parked on the key store - PPA never reached yet

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);

    const jwsContext = { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.jws' };
    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('DFSP public-key store recovered'), jwsContext);
    // The defect this mirrors from the PII side (Phase 6): a recovered
    // outcome must still be delivered to PPA, never advanced on tokenization/
    // signature recovery alone.
    expect(ppaClient.deliver).toHaveBeenCalledTimes(1);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    expect(metrics.incrementForwarded).toHaveBeenCalledWith('QUOTE');
  });

  it('does not resume on a recovered reprobe whose own offset-advance call fails - retries the commit on the next tick instead', async () => {
    const kafka = buildKafka();
    kafka.advance.mockRejectedValueOnce(new Error('broker unreachable')).mockResolvedValue(undefined);
    const logger = buildLogger();
    const jwsBreaker = buildBreaker(5);
    const config = buildJwsRetryConfig({ circuitBreakerThreshold: 5, reprobeIntervalMs: 20 });
    flakyVerifyJws(3);
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: config,
      jwsBreaker,
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unhandled failure reprobing a parked event'), expect.any(Error), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.jws',
    });
    expect(kafka.resume).not.toHaveBeenCalled();

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
  });

  it('an unhandled exception inside a reprobe is caught, logged, and does not stop the retry loop', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const jwsBreaker = buildBreaker(5);
    const config = buildJwsRetryConfig({ circuitBreakerThreshold: 5, reprobeIntervalMs: 20 });
    let calls = 0;
    jest.spyOn(jwsVerificationService, 'verifyJws').mockImplementation(() => {
      calls += 1;
      if (calls <= 3) return { outcome: 'key-unavailable', reason: 'directory unreadable' }; // burst exhausts, parks
      if (calls === 4) throw new Error('boom'); // first reprobe throws
      return { outcome: 'valid' }; // every reprobe after that recovers
    });
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: config,
      jwsBreaker,
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unhandled failure reprobing a parked event'), expect.any(Error), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.jws',
    });
    expect(kafka.resume).not.toHaveBeenCalled();

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(kafka.resume).toHaveBeenCalledWith(2);
  });
});

/**
 * The two transient-dependency domains are checked in the pipeline's own
 * order (JWS before PII) and re-checked after every burst, precisely so a
 * reprobe that resolves one domain's outage can still catch the *other's*
 * fresh outage on the same record, rather than mis-handing it to
 * `resolveOutcome` as if it were ready (`resolveTransient`'s own comment has
 * the full account of why - both secrets can live on the same mounted
 * volume, so a shared underlying outage clearing can plausibly resolve one
 * a moment before the other). This is new behaviour beyond a plain
 * duplication of the PII mechanism, so it gets its own explicit coverage
 * (engineering-rules.md §10.2's "every race").
 */
describe('createIngestionHandler - chained JWS/PII domain recovery (qa-review-findings.md F-01)', () => {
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

  const flushBurst = async (): Promise<void> => {
    await jest.advanceTimersByTimeAsync(1);
  };

  it('a JWS burst that recovers into a fresh PII outage retries PII next, rather than forwarding or mis-logging the outcome', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    // JWS: unavailable for the initial attempt only, valid from the first retry onward.
    let jwsCalls = 0;
    jest
      .spyOn(jwsVerificationService, 'verifyJws')
      .mockImplementation(() => (jwsCalls++ < 1 ? { outcome: 'key-unavailable', reason: 'directory unreadable' } : { outcome: 'valid' }));
    // PII: available for JWS's own doomed first attempt (never reached), then unavailable throughout the PII burst, recovering on the first PII reprobe.
    let piiCalls = 0;
    const secretStore: jest.Mocked<PiiSecretStore> = {
      getSecret: jest.fn(() =>
        piiCalls++ < 3
          ? ({ outcome: 'unavailable', reason: 'secret file unreadable' } satisfies PiiSecretLookupResult)
          : ({ outcome: 'available', secret: Buffer.from('test-secret') } satisfies PiiSecretLookupResult),
      ),
    };
    const piiConfig = buildPiiRetryConfig({ circuitBreakerThreshold: 5, reprobeIntervalMs: 20 });
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics,
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildBreaker(),
      jwsValidationDisabled: false,
      piiRetry: piiConfig,
      piiBreaker: buildBreaker(5),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });

    // JWS's own burst resolves it (1 initial + 1 retry); the resolved outcome
    // is immediately re-checked against PII, which is unavailable, so a PII
    // burst starts in the same tick - both bursts flush under one advance.
    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    // Parked on PII now, not forwarded and not logged as any kind of envelope failure.
    expect(kafka.advance).not.toHaveBeenCalled();
    expect(kafka.pause).toHaveBeenCalledWith(2);
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining('PII secret store still unavailable'),
      undefined,
      expect.objectContaining({ serviceOperation: 'ingestion.pii' }),
    );
    expect(logger.error).not.toHaveBeenCalledWith(expect.stringContaining('schema validation'), expect.anything(), expect.anything());

    // PII's own reprobe recovers it - the record is now fully forwarded.
    await jest.advanceTimersByTimeAsync(piiConfig.reprobeIntervalMs);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    expect(metrics.incrementForwarded).toHaveBeenCalledWith('QUOTE');
  });
});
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
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.ppa-delivery',
    });
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.pause).not.toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('parks after exhausting the retry burst - pauses the partition, does not advance, raises a retry-exhaustion alert', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const breaker = buildBreaker(5);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 5 });
    const secretStore = alwaysUnavailable();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert,
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    const piiContext = { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.pii' };
    expect(kafka.pause).toHaveBeenCalledWith(2);
    expect(kafka.advance).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('parking event, pausing partition 2'), undefined, piiContext);
    expect(alert.raiseRetryExhaustionAlert).toHaveBeenCalledWith(expect.stringContaining('parking event, pausing partition 2'), piiContext);
    // Below the threshold (5) after just the burst's own single count - no trip yet.
    expect(logger.error).not.toHaveBeenCalledWith(expect.stringContaining('Circuit breaker tripped'), undefined, piiContext);
    expect(alert.raiseBreakerTripAlert).not.toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('heartbeats kafkajs mid-burst rather than relying solely on the F-07 session-timeout margin (qa-review-findings.md F-08) - once per retry, none of which do their own I/O', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const breaker = buildBreaker(5);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 5 });
    const secretStore = alwaysUnavailable();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });
    const message = toMessage(findRecord(cases, 'postQuotes', 'start'));

    const settled = handler(message);
    await flushBurst();
    await settled;

    expect(message.heartbeat).toHaveBeenCalledTimes(config.maxRetries); // one per retry - never on the initial, un-retried attempt
    verifySpy.mockRestore();
  });

  it('trips the breaker exactly once, at the configured threshold, raises exactly one breaker-trip alert, and never re-raises on later failures', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const breaker = buildBreaker(1);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 1, reprobeIntervalMs: 20 });
    const secretStore = alwaysUnavailable();
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert,
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    const tripContext = { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.pii' };
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining('Circuit breaker tripped: 1 consecutive PII secret store failures'),
      undefined,
      tripContext,
    );
    expect(alert.raiseBreakerTripAlert).toHaveBeenCalledWith(
      expect.stringContaining('Circuit breaker tripped: 1 consecutive PII secret store failures'),
      tripContext,
    );
    const tripCallsAfterBurst = logger.error.mock.calls.filter((call) => String(call[0]).includes('Circuit breaker tripped')).length;
    expect(tripCallsAfterBurst).toBe(1);
    expect(alert.raiseBreakerTripAlert).toHaveBeenCalledTimes(1);

    // Two more failed reprobes - still tripped, but the trip message must not repeat.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs * 2);
    const tripCallsAfterReprobes = logger.error.mock.calls.filter((call) => String(call[0]).includes('Circuit breaker tripped')).length;
    expect(tripCallsAfterReprobes).toBe(1);
    expect(alert.raiseBreakerTripAlert).toHaveBeenCalledTimes(1);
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
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled; // parked - the handler's own promise has resolved without advancing
    expect(kafka.advance).not.toHaveBeenCalled();

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);

    const piiContext = { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.pii' };
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('PII secret store recovered'), piiContext);
    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.ppa-delivery',
    });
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
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    // First reprobe: tokenization recovers, but the commit itself fails -
    // inside `resolveOutcome` now (shared with the fresh-record path, the
    // fix for the PII-recovery-skips-PPA-delivery defect this phase found),
    // so the failure surfaces through this function's own generic
    // "unhandled failure" catch rather than a bespoke advance-failure
    // message - genuinely less specific wording, a deliberate, small,
    // documented trade for no longer bypassing PPA delivery on recovery.
    // The behaviour that actually matters is unchanged: not resumed yet,
    // and the next reprobe tick retries the whole thing, including the
    // commit.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unhandled failure reprobing a parked event'), expect.any(Error), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.pii',
    });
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
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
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
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unhandled failure reprobing a parked event'), expect.any(Error), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.pii',
    });
    expect(kafka.resume).not.toHaveBeenCalled();

    // The loop kept going past the thrown reprobe and eventually recovers.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(kafka.resume).toHaveBeenCalledWith(2);
    verifySpy.mockRestore();
  });
});

/**
 * `plan.md` §8's own last two checklist items: "retry exhaustion and
 * circuit breaking are two coordinated mechanisms, not one" and "every
 * pause paired with a re-probe that can resume it" - `parkAndReprobePpa`,
 * mirroring the PII suite above almost exactly (same fake-timer/pinned-jitter
 * discipline, same reasoning for why). What differs, each with its own test
 * below: a PPA reprobe can resolve to a `client-error`, not just success/
 * still-failing (`parkAndReprobePpa`'s own comment on why both resume and
 * reset the breaker), and the breaker itself is scoped **per partition**
 * (`PpaCircuitBreaker`) rather than process-wide.
 */
describe('createIngestionHandler - PPA delivery park, reprobe, and per-partition circuit breaker (plan.md §8)', () => {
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

  /** Flushes the (near-instant, pinned-random) initial retry burst without touching the reprobe interval's own timers - mirrors the PII suite's own `flushBurst`. */
  const flushBurst = async (): Promise<void> => {
    await jest.advanceTimersByTimeAsync(1);
  };

  it('parks after exhausting the retry burst - pauses the partition, does not advance, raises a retry-exhaustion alert', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const ppaClient = buildPpaClient({ outcome: 'server-error', status: 503, body: '' });
    const handler = buildForwardingHandler(
      ppaClient,
      kafka,
      logger,
      buildPpaRetryConfig({ maxRetries: 2, reprobeIntervalMs: 20 }),
      undefined,
      undefined,
      alert,
    );

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    const ppaContext = { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.ppa-delivery' };
    expect(kafka.pause).toHaveBeenCalledWith(2);
    expect(kafka.advance).not.toHaveBeenCalled();
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('parking event, pausing partition 2'), undefined, ppaContext);
    expect(alert.raiseRetryExhaustionAlert).toHaveBeenCalledWith(expect.stringContaining('parking event, pausing partition 2'), ppaContext);
    // Below the threshold (5, the default) after just the burst's own single count - no trip yet.
    expect(logger.error).not.toHaveBeenCalledWith(expect.stringContaining('Circuit breaker tripped'), undefined, ppaContext);
    expect(alert.raiseBreakerTripAlert).not.toHaveBeenCalled();
  });

  it('trips the breaker exactly once, at the configured threshold, raises exactly one breaker-trip alert, and never re-raises on later failures', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const ppaBreaker = buildPpaBreaker(1);
    const ppaClient = buildPpaClient({ outcome: 'server-error', status: 503, body: '' });
    const config = buildPpaRetryConfig({ maxRetries: 2, reprobeIntervalMs: 20 });
    const handler = buildForwardingHandler(ppaClient, kafka, logger, config, ppaBreaker, undefined, alert);

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    const tripContext = { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.ppa-delivery' };
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining('Circuit breaker tripped for partition 2: 1 consecutive PPA delivery failures'),
      undefined,
      tripContext,
    );
    expect(alert.raiseBreakerTripAlert).toHaveBeenCalledWith(
      expect.stringContaining('Circuit breaker tripped for partition 2: 1 consecutive PPA delivery failures'),
      tripContext,
    );
    const tripCallsAfterBurst = logger.error.mock.calls.filter((call) => String(call[0]).includes('Circuit breaker tripped')).length;
    expect(tripCallsAfterBurst).toBe(1);
    expect(alert.raiseBreakerTripAlert).toHaveBeenCalledTimes(1);

    // Two more failed reprobes - still tripped, but the trip message must not repeat.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs * 2);
    const tripCallsAfterReprobes = logger.error.mock.calls.filter((call) => String(call[0]).includes('Circuit breaker tripped')).length;
    expect(tripCallsAfterReprobes).toBe(1);
    expect(alert.raiseBreakerTripAlert).toHaveBeenCalledTimes(1);
  });

  it('re-arms the next reprobe tick from a `finally` block even when the tick itself throws and the logger it reports through also throws (qa-review-findings.md F-10)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const alert = buildAlert();
    const parkRegistry = buildParkRegistry();
    const config = buildPpaRetryConfig({ maxRetries: 0, reprobeIntervalMs: 20 });
    let calls = 0;
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest.fn().mockImplementation(async () => {
        calls += 1;
        // The initial delivery (call 1) parks the event; the first reprobe
        // tick (call 2) is a genuine escaped exception, not a delivery
        // result - the exact escape hatch this fix closes, not the ordinary
        // "still transient" path.
        if (calls === 2) throw new Error('boom');
        return { outcome: 'server-error', status: 503, body: '' };
      }),
      probeReady: jest.fn().mockResolvedValue(true),
    };
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient,
      ppaRetry: config,
      ppaBreaker: buildPpaBreaker(5),
      parkRegistry,
    });
    jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;
    expect(calls).toBe(1);

    // The reprobe's own `catch` also throws while trying to log the failure
    // - the empty inner `catch` ("nothing left to log with") must swallow
    // this without skipping the `finally`'s re-arm.
    logger.error.mockImplementationOnce(() => {
      throw new Error('logger transport broken');
    });

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs); // tick 1: call 2, throws; logger.error also throws.
    expect(calls).toBe(2);

    // Despite both throws, the loop re-armed: a further interval produces
    // another attempt, proving the chain did not die silently.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs); // tick 2: call 3.
    expect(calls).toBe(3);
  });

  it('parkRegistry tracks the PPA park end-to-end - registered on park, deregistered on recovery, and its retrigger closure genuinely re-invokes the loop (qa-review-findings.md F-10)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const parkRegistry = buildParkRegistry();
    const config = buildPpaRetryConfig({ maxRetries: 0, reprobeIntervalMs: 20 });
    let calls = 0;
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest.fn().mockImplementation(async () => {
        calls += 1;
        return calls === 1 ? { outcome: 'server-error', status: 503, body: '' } : { outcome: 'success' };
      }),
      probeReady: jest.fn().mockResolvedValue(true),
    };
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics: buildMetrics(),
      alert: buildAlert(),
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient,
      ppaRetry: config,
      ppaBreaker: buildPpaBreaker(5),
      parkRegistry,
    });
    jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    const [parked] = parkRegistry.snapshot();
    expect(parked).toMatchObject({ partition: 2, kind: 'ppa' });

    // Simulating exactly what `park-watchdog.service.ts` does on a stale
    // tick - `retrigger` reaches into the real, still-parked reprobe loop
    // and genuinely re-invokes it, recovering the record immediately rather
    // than waiting out `reprobeIntervalMs`.
    parkRegistry.retrigger(2);
    await jest.advanceTimersByTimeAsync(1);

    expect(calls).toBe(2);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    expect(parkRegistry.snapshot()).toHaveLength(0);
  });

  describe("the breaker trip gates reprobe behaviour itself (qa-review-findings.md F-05, core-knowledge.md §3.5's two stages)", () => {
    it('below the circuit-breaker threshold, reprobe ticks retry the parked event directly and never probe health', async () => {
      const kafka = buildKafka();
      const logger = buildLogger();
      // High threshold - the park below (1 failure) plus two more failed reprobes (3 total) never reaches it.
      const ppaBreaker = buildPpaBreaker(5);
      const config = buildPpaRetryConfig({ maxRetries: 0, reprobeIntervalMs: 20 });
      const ppaClient = buildPpaClient({ outcome: 'server-error', status: 503, body: '' });
      const handler = buildForwardingHandler(ppaClient, kafka, logger, config, ppaBreaker);

      const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
      await flushBurst();
      await settled; // parks - 1 failure, breaker not tripped (threshold 5)

      await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs * 2);

      expect(ppaClient.probeReady).not.toHaveBeenCalled();
      // 1 initial (parking) attempt + 2 reprobe ticks, each a real deliver call - never gated.
      expect(ppaClient.deliver).toHaveBeenCalledTimes(3);
    });

    it('once tripped, reprobe ticks probe PPA health first and never attempt a real delivery while the probe keeps failing - a probe failure counts toward the same consecutive-failure count a delivery failure would, without repeating the trip message or alert', async () => {
      const kafka = buildKafka();
      const logger = buildLogger();
      const alert = buildAlert();
      const ppaBreaker = buildPpaBreaker(2);
      // Seed one prior failure on this partition so this record's own park is the SECOND consecutive failure,
      // crossing the threshold immediately - the same "drive two parks on one partition" shape the remediation
      // doc describes, without the nondeterminism of two concurrently-parked records sharing one breaker.
      ppaBreaker.recordFailure(2);
      const config = buildPpaRetryConfig({ maxRetries: 0, reprobeIntervalMs: 20 });
      const ppaClient: jest.Mocked<PpaClient> = {
        deliver: jest.fn().mockResolvedValue({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult),
        probeReady: jest.fn().mockResolvedValueOnce(false).mockResolvedValueOnce(false).mockResolvedValue(true),
      };
      const handler = buildForwardingHandler(ppaClient, kafka, logger, config, ppaBreaker, undefined, alert);

      const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
      await flushBurst();
      await settled; // parks - this is the breaker's second consecutive failure, so it is tripped from the start
      expect(ppaClient.deliver).toHaveBeenCalledTimes(1); // only the initial (parking) attempt - maxRetries: 0

      await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
      expect(ppaClient.probeReady).toHaveBeenCalledTimes(1);
      expect(ppaClient.deliver).toHaveBeenCalledTimes(1); // the failed probe earned this tick no delivery attempt

      await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
      expect(ppaClient.probeReady).toHaveBeenCalledTimes(2);
      expect(ppaClient.deliver).toHaveBeenCalledTimes(1); // still gated

      const tripCalls = logger.error.mock.calls.filter((call) => String(call[0]).includes('Circuit breaker tripped')).length;
      expect(tripCalls).toBe(1); // tripped once, at the park - two probe failures since then never repeat the message
      expect(alert.raiseBreakerTripAlert).toHaveBeenCalledTimes(1);

      await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
      expect(ppaClient.probeReady).toHaveBeenCalledTimes(3);
      // The third probe finally succeeds - this tick earns its one real delivery attempt, which is still 503.
      expect(ppaClient.deliver).toHaveBeenCalledTimes(2);
      expect(kafka.advance).not.toHaveBeenCalled();
      expect(kafka.resume).not.toHaveBeenCalled();
    });

    it('a probe success is not itself a recovery - only the delivery attempt that follows resolves the parked event, resumes the partition, and resets the breaker', async () => {
      const kafka = buildKafka();
      const logger = buildLogger();
      const ppaBreaker = buildPpaBreaker(2);
      ppaBreaker.recordFailure(2);
      const config = buildPpaRetryConfig({ maxRetries: 0, reprobeIntervalMs: 20 });
      const ppaClient: jest.Mocked<PpaClient> = {
        deliver: jest
          .fn()
          .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult) // the parking attempt
          .mockResolvedValue({ outcome: 'success' } satisfies PpaDeliveryResult), // the attempt the successful probe below earns
        probeReady: jest.fn().mockResolvedValue(true),
      };
      const handler = buildForwardingHandler(ppaClient, kafka, logger, config, ppaBreaker);

      const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
      await flushBurst();
      await settled;

      await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);

      expect(ppaClient.probeReady).toHaveBeenCalledTimes(1);
      expect(ppaClient.deliver).toHaveBeenCalledTimes(2);
      expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
      expect(kafka.resume).toHaveBeenCalledWith(2);
    });
  });

  it('a parked event recovers on a later reprobe - advances its own offset, resumes the partition, resets the breaker, logs Forwarded', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaBreaker = buildPpaBreaker(1);
    const config = buildPpaRetryConfig({ maxRetries: 2, reprobeIntervalMs: 20 });
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest
        .fn()
        // Initial attempt + both burst retries (3 calls): still transient. First reprobe onward: recovered.
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValue({ outcome: 'success' } satisfies PpaDeliveryResult),
      // threshold 1 - already tripped the moment the burst parks, so the very next tick probes first (qa-review-findings.md F-05); this test is about recovery detection, not the probe gate itself, so the probe always succeeds.
      probeReady: jest.fn().mockResolvedValue(true),
    };
    const handler = buildForwardingHandler(ppaClient, kafka, logger, config, ppaBreaker);

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled; // parked - the handler's own promise has resolved without advancing
    expect(kafka.advance).not.toHaveBeenCalled();

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);

    const ppaContext = { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.ppa-delivery' };
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('PPA recovered'), ppaContext);
    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), ppaContext);
  });

  it('a parked event resolves on a later reprobe as a client-error - logs the full envelope, advances, resumes the partition, and resets the breaker (a 4xx is itself proof PPA is reachable again)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaBreaker = buildPpaBreaker(1);
    const config = buildPpaRetryConfig({ maxRetries: 2, reprobeIntervalMs: 20 });
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest
        .fn()
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValue({ outcome: 'client-error', status: 400, body: '' } satisfies PpaDeliveryResult),
      // threshold 1 - already tripped the moment the burst parks (qa-review-findings.md F-05); the probe always succeeds so the tick proceeds to deliver.
      probeReady: jest.fn().mockResolvedValue(true),
    };
    const handler = buildForwardingHandler(ppaClient, kafka, logger, config, ppaBreaker);

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);

    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('PPA recovered'), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.ppa-delivery',
    });
    const permanentRejection = logger.error.mock.calls.find((call) => String(call[0]).includes('permanent, advancing'));
    expect(permanentRejection?.[0]).toContain('HTTP 400');
  });

  it('does not resume on a recovered reprobe whose own offset-advance call fails - retries the commit on the next tick instead', async () => {
    const kafka = buildKafka();
    kafka.advance.mockRejectedValueOnce(new Error('broker unreachable')).mockResolvedValue(undefined);
    const logger = buildLogger();
    const config = buildPpaRetryConfig({ maxRetries: 2, reprobeIntervalMs: 20 });
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest
        .fn()
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValue({ outcome: 'success' } satisfies PpaDeliveryResult),
      // Default breaker threshold (5) is never reached in this test - never tripped, so never called.
      probeReady: jest.fn(),
    };
    const handler = buildForwardingHandler(ppaClient, kafka, logger, config);

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    // First reprobe: delivery recovers, but the commit itself fails.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining('Failed to advance offset for a recovered parked event'),
      expect.any(Error),
      { correlationId: expect.any(String), eventType: 'QUOTE', serviceOperation: 'ingestion.ppa-delivery' },
    );
    expect(kafka.resume).not.toHaveBeenCalled();

    // Second reprobe: commit now succeeds.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
  });

  it('an unhandled exception inside a reprobe is caught, logged, and does not stop the retry loop', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const config = buildPpaRetryConfig({ maxRetries: 2, reprobeIntervalMs: 20 });
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest
        .fn()
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult) // burst exhausts, parks
        .mockRejectedValueOnce(new Error('boom')) // first reprobe throws
        .mockResolvedValue({ outcome: 'success' } satisfies PpaDeliveryResult), // every reprobe after that recovers
      // Default breaker threshold (5) is never reached in this test - never tripped, so never called.
      probeReady: jest.fn(),
    };
    const handler = buildForwardingHandler(ppaClient, kafka, logger, config);

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unhandled failure reprobing a parked event'), expect.any(Error), {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.ppa-delivery',
    });
    expect(kafka.resume).not.toHaveBeenCalled();

    // The loop kept going past the thrown reprobe and eventually recovers.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);
    expect(kafka.resume).toHaveBeenCalledWith(2);
  });

  it("counts each partition independently - one partition's own trip pauses only that partition, never another", async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const ppaBreaker = buildPpaBreaker(1);
    const config = buildPpaRetryConfig({ maxRetries: 0, reprobeIntervalMs: 20 });
    const failingClient = buildPpaClient({ outcome: 'server-error', status: 503, body: '' });
    const healthyClient = buildPpaClient({ outcome: 'success' });

    const partition2Handler = buildForwardingHandler(failingClient, kafka, logger, config, ppaBreaker);
    const partition5Handler = buildForwardingHandler(healthyClient, kafka, logger, config, ppaBreaker);

    await partition2Handler(toMessage(findRecord(cases, 'postQuotes', 'start'), 2, '76316'));
    await partition5Handler(toMessage(findRecord(cases, 'postQuotes', 'start'), 5, '99001'));

    // Partition 2 tripped and paused; partition 5's own delivery succeeded normally, entirely unaffected.
    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Circuit breaker tripped for partition 2'), undefined, {
      correlationId: expect.any(String),
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.ppa-delivery',
    });
    expect(kafka.pause).toHaveBeenCalledWith(2);
    expect(kafka.pause).not.toHaveBeenCalledWith(5);
    expect(kafka.advance).toHaveBeenCalledWith(5, '99001');
  });
});

/**
 * **The regression test for the defect Phase 6's own metrics work found**
 * (`resolveOutcome`'s own comment has the full account): before this phase,
 * a record recovering from a PII-secret park advanced the offset and logged
 * "Forwarded" without ever calling `ppaClient.deliver` - this suite's own
 * pre-Phase-6 version of the PII-recovery test never asserted `deliver` was
 * called at all, so the gap passed silently. These tests assert it directly.
 */
describe('createIngestionHandler - a PII-recovered record still owes PPA a real delivery (Phase 6 regression)', () => {
  const flakySecretStore = (failCount: number): jest.Mocked<PiiSecretStore> => {
    let calls = 0;
    const unavailable: PiiSecretLookupResult = { outcome: 'unavailable', reason: 'secret file unreadable' };
    const available: PiiSecretLookupResult = { outcome: 'available', secret: Buffer.from('test-secret') };
    return { getSecret: jest.fn(() => (calls++ < failCount ? unavailable : available)) };
  };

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

  const flushBurst = async (): Promise<void> => {
    await jest.advanceTimersByTimeAsync(1);
  };

  it('calls ppaClient.deliver with the recovered envelope, and only advances/logs Forwarded once PPA confirms 200 - never on tokenization recovery alone', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    const alert = buildAlert();
    const breaker = buildBreaker(5);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 5, reprobeIntervalMs: 20 });
    // Unavailable for the initial attempt + both burst retries; available from the first reprobe onward.
    const secretStore = flakySecretStore(3);
    const ppaClient = buildPpaClient({ outcome: 'success' });
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics,
      alert,
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient,
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;
    expect(ppaClient.deliver).not.toHaveBeenCalled(); // still parked on the PII secret - PPA never reached yet

    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);

    // The defect: this used to pass with `ppaClient.deliver` never called at all.
    expect(ppaClient.deliver).toHaveBeenCalledTimes(1);
    expect(ppaClient.deliver).toHaveBeenCalledWith(expect.objectContaining({ eventType: 'QUOTE' }));
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    expect(kafka.resume).toHaveBeenCalledWith(2);
    expect(metrics.incrementForwarded).toHaveBeenCalledWith('QUOTE');
    expect(metrics.incrementDeliveryOutcome).toHaveBeenCalledWith('success');
    verifySpy.mockRestore();
  });

  it('a PII recovery whose own PPA delivery is still down parks under ppaBreaker instead - never resumes on top of it, and never claims Forwarded', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    const alert = buildAlert();
    const breaker = buildBreaker(5);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 5, reprobeIntervalMs: 20 });
    const secretStore = flakySecretStore(3);
    const ppaClient = buildPpaClient({ outcome: 'server-error', status: 503, body: '' });
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics,
      alert,
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient,
      ppaRetry: buildPpaRetryConfig({ maxRetries: 0, reprobeIntervalMs: 20 }),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await flushBurst();
    await settled;

    // PII's own reprobe tick: tokenization recovers, but PPA is still down -
    // hands off to parkAndReprobePpa rather than resuming.
    await jest.advanceTimersByTimeAsync(config.reprobeIntervalMs);

    expect(ppaClient.deliver).toHaveBeenCalledTimes(1);
    expect(kafka.advance).not.toHaveBeenCalled();
    // Resumed once by nothing yet - the PII park's own resume must NOT have
    // fired on top of parkAndReprobePpa's own (separate) pause.
    expect(kafka.resume).not.toHaveBeenCalled();
    expect(logger.log).not.toHaveBeenCalledWith(expect.stringContaining('Forwarded'), expect.anything());
    // Still paused, now for a PPA reason - kafka.pause called exactly twice: once for the PII park, once for the PPA park.
    expect(kafka.pause).toHaveBeenCalledTimes(2);
    verifySpy.mockRestore();
  });
});

/** Phase 6 (`plan.md` §9): metric calls, spot-checked at a representative site per metric - the full skip/rejection/breaker/gauge sweep already runs, unasserted, through every other test in this file via `buildMetrics()`; this block is where each metric's own call shape is pinned down explicitly. */
describe('createIngestionHandler - metrics (plan.md §9)', () => {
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

  it('increments mla_skipped_total for a structural (Phase 2) skip reason', async () => {
    const kafka = buildKafka();
    const metrics = buildMetrics();
    const alert = buildAlert();
    const handler = createIngestionHandler({
      kafka,
      logger: buildLogger(),
      metrics,
      alert,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'egress')));

    expect(metrics.incrementSkip).toHaveBeenCalledWith('egress');
  });

  it('increments mla_rejected_total for a permanent (JWS/envelope) rejection reason', async () => {
    const kafka = buildKafka();
    const metrics = buildMetrics();
    const alert = buildAlert();
    const handler = createIngestionHandler({
      kafka,
      logger: buildLogger(),
      metrics,
      alert,
      keyStore: buildKeyStore(),
      secretStore: buildSecretStore(),
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig(),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'missing-signature' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(metrics.incrementRejection).toHaveBeenCalledWith('missing-signature');
    verifySpy.mockRestore();
  });

  it('increments mla_rejected_total{reason="client-error"} on a PPA 4xx', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    const ppaClient = buildPpaClient({ outcome: 'client-error', status: 400, body: '' });
    const handler = buildForwardingHandler(ppaClient, kafka, logger, buildPpaRetryConfig(), buildPpaBreaker(), metrics);

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(metrics.incrementRejection).toHaveBeenCalledWith('client-error');
  });

  it('increments mla_forwarded_total and observes mla_ack_latency_ms on a successful delivery, never on a skip', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    const ppaClient = buildPpaClient({ outcome: 'success' });
    const handler = buildForwardingHandler(ppaClient, kafka, logger, buildPpaRetryConfig(), buildPpaBreaker(), metrics);

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(metrics.incrementForwarded).toHaveBeenCalledWith('QUOTE');
    expect(metrics.observeAckLatencyMs).toHaveBeenCalledTimes(1);
    expect(metrics.observeAckLatencyMs).toHaveBeenCalledWith(expect.any(Number));

    metrics.incrementForwarded.mockClear();
    metrics.observeAckLatencyMs.mockClear();
    await handler(toMessage(findRecord(cases, 'postQuotes', 'egress')));
    expect(metrics.incrementForwarded).not.toHaveBeenCalled();
    expect(metrics.observeAckLatencyMs).not.toHaveBeenCalled();
  });

  it('increments mla_ppa_delivery_outcomes_total once per real HTTP round trip, including retries', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    const ppaClient: jest.Mocked<PpaClient> = {
      deliver: jest
        .fn()
        .mockResolvedValueOnce({ outcome: 'server-error', status: 503, body: '' } satisfies PpaDeliveryResult)
        .mockResolvedValueOnce({ outcome: 'success' } satisfies PpaDeliveryResult),
      // Recovers within the burst - never parks, so the probe gate (qa-review-findings.md F-05) never engages.
      probeReady: jest.fn(),
    };
    const handler = buildForwardingHandler(ppaClient, kafka, logger, buildPpaRetryConfig(), buildPpaBreaker(), metrics);

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await jest.advanceTimersByTimeAsync(1);
    await settled;

    expect(metrics.incrementDeliveryOutcome).toHaveBeenCalledTimes(2);
    expect(metrics.incrementDeliveryOutcome).toHaveBeenNthCalledWith(1, 'server-error');
    expect(metrics.incrementDeliveryOutcome).toHaveBeenNthCalledWith(2, 'success');
  });

  it('reflects mla_pii_breaker_state through a trip and its own recovery', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    const alert = buildAlert();
    const breaker = buildBreaker(1);
    const config = buildPiiRetryConfig({ circuitBreakerThreshold: 1, reprobeIntervalMs: 20 });
    const secretStore: jest.Mocked<PiiSecretStore> = {
      getSecret: jest.fn().mockReturnValue({ outcome: 'unavailable', reason: 'secret file unreadable' } satisfies PiiSecretLookupResult),
    };
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics,
      alert,
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: config,
      piiBreaker: breaker,
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await jest.advanceTimersByTimeAsync(1);
    await settled;

    expect(metrics.setPiiBreakerState).toHaveBeenLastCalledWith(true);
    verifySpy.mockRestore();
  });

  it('reflects mla_ppa_breaker_state per partition through a trip', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    const ppaBreaker = buildPpaBreaker(1);
    const ppaClient = buildPpaClient({ outcome: 'server-error', status: 503, body: '' });
    const handler = buildForwardingHandler(
      ppaClient,
      kafka,
      logger,
      buildPpaRetryConfig({ maxRetries: 0, reprobeIntervalMs: 20 }),
      ppaBreaker,
      metrics,
    );

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(metrics.setPpaBreakerState).toHaveBeenCalledWith(2, true);
  });

  it('increments mla_tokenization_failures_total and raises a tokenization-failure alert for every attempt that hits an unavailable secret, including retries (plan.md §9 checklist item 4)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const metrics = buildMetrics();
    const alert = buildAlert();
    const secretStore: jest.Mocked<PiiSecretStore> = {
      getSecret: jest.fn().mockReturnValue({ outcome: 'unavailable', reason: 'secret file unreadable' } satisfies PiiSecretLookupResult),
    };
    const handler = createIngestionHandler({
      kafka,
      logger,
      metrics,
      alert,
      keyStore: buildKeyStore(),
      secretStore,
      jwsRetry: buildJwsRetryConfig(),
      jwsBreaker: buildJwsBreaker(),
      jwsValidationDisabled: false,
      piiRetry: buildPiiRetryConfig({ maxRetries: 2, retryBaseMs: 10 }),
      piiBreaker: buildBreaker(),
      ppaClient: buildPpaClient(),
      ppaRetry: buildPpaRetryConfig(),
      ppaBreaker: buildPpaBreaker(),
      parkRegistry: buildParkRegistry(),
    });
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValue({ outcome: 'valid' });

    const settled = handler(toMessage(findRecord(cases, 'postQuotes', 'start')));
    await jest.advanceTimersByTimeAsync(1);
    await settled;

    // Initial attempt + 2 retries, all unavailable.
    expect(metrics.incrementTokenizationFailure).toHaveBeenCalledTimes(3);
    expect(alert.raiseTokenizationFailureAlert).toHaveBeenCalledTimes(3);
    expect(alert.raiseTokenizationFailureAlert).toHaveBeenCalledWith(expect.stringContaining('PII tokenization failed'), {
      correlationId: expect.any(String) as string,
      eventType: 'QUOTE',
      serviceOperation: 'ingestion.pii',
    });
    verifySpy.mockRestore();
  });
});
