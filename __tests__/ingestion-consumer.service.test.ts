// SPDX-License-Identifier: Apache-2.0
import { createIngestionHandler } from '../src/services/ingestion-consumer.service';
import * as envelopeSchemaValidatorService from '../src/services/envelope-schema-validator.service';
import * as ingestionService from '../src/services/ingestion.service';
import * as jwsVerificationService from '../src/services/jws-verification.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { ConsumedMessage, KafkaConnection } from '../src/interfaces/kafka.interface';
import type { PublicKeyStore } from '../src/interfaces/jws.interface';
import type { Logger } from '../src/interfaces/logger.interface';
import type { PiiSecretStore } from '../src/interfaces/pii.interface';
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

const buildKafka = (): jest.Mocked<Pick<KafkaConnection, 'advance'>> => ({ advance: jest.fn().mockResolvedValue(undefined) });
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

describe('createIngestionHandler - advances the offset unconditionally, logs distinctly per outcome (plan.md §5)', () => {
  it('logs and advances for a forwarded record', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), 'ingestion');
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
    verifySpy.mockRestore();
  });

  it('logs at error and advances for an unreadable record', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());

    await handler({ partition: 2, offset: '76316', key: null, value: null, headers: {}, timestamp: '1' });

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unreadable record'), undefined, 'ingestion');
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
  });

  it('logs at warn and advances for an FX-quote rejection - never silently identical to an ordinary skip', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());
    const first = fxRejections[0];
    if (first === undefined) throw new Error('fixture is empty');

    await handler(toMessage(first.value.payload));

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('FX-quote rejected'), 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
  });

  it("logs at warn and advances for an unclassifiable outcome - covers this wrapper's own switch, since processRecord itself can never produce this reason today (ingestion.service.test.ts's own note on why)", async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());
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
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());

    await handler(toMessage(findRecord(cases, operation, action)));

    expect(logger.debug).toHaveBeenCalledWith(expect.stringContaining(`Skipped (${reason})`), 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
  });

  it("never lets an exception escape - an advance failure is caught and logged, not thrown (the port's own contract)", async () => {
    const kafka: jest.Mocked<Pick<KafkaConnection, 'advance'>> = { advance: jest.fn().mockRejectedValue(new Error('broker unreachable')) };
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });

    await expect(handler(toMessage(findRecord(cases, 'postQuotes', 'start')))).resolves.toBeUndefined();

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unhandled failure'), expect.any(Error), 'ingestion');
    verifySpy.mockRestore();
  });

  it('logs a SECURITY-marked error and advances for a missing signature (US-MLA-05 AC)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'missing-signature' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('SECURITY: missing FSPIOP-Signature'), undefined, 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('logs a SECURITY-marked error and advances for an invalid signature, carrying the reason (US-MLA-05 AC)', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());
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
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());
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

  it('logs a plain (non-SECURITY) error and advances for a PII secret store outage - US-PII-02/plan.md §7.1 #1, distinct from every other failure counter', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const secretStore: jest.Mocked<PiiSecretStore> = {
      getSecret: jest.fn().mockReturnValue({ outcome: 'unavailable', reason: 'secret file unreadable' }),
    };
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), secretStore);
    const verifySpy = jest.spyOn(jwsVerificationService, 'verifyJws').mockReturnValueOnce({ outcome: 'valid' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    const [message] = logger.error.mock.calls[0] as [string];
    expect(message).toContain('PII secret store unavailable');
    expect(message).toContain('secret file unreadable');
    expect(message).not.toContain('SECURITY');
    expect(kafka.advance).toHaveBeenCalled();
    verifySpy.mockRestore();
  });

  it('logs at error and advances for an incomplete envelope - a real stripped record, not a mocked outcome, since buildEnvelope is a real pure function', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());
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
    const handler = createIngestionHandler(kafka, logger, buildKeyStore(), buildSecretStore());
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
