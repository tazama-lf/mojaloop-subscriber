// SPDX-License-Identifier: Apache-2.0
import { generateKeyPairSync, sign as cryptoSign } from 'node:crypto';
import { buildEnvelopeFromKafkaValue } from '../src/services/envelope-pipeline.service';
import * as envelopeSchemaValidatorService from '../src/services/envelope-schema-validator.service';
import { selectPayload } from '../src/services/payload-selection.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { PublicKeyStore } from '../src/interfaces/jws.interface';
import classificationCases from './fixtures/curated/classification-cases.json';
import fxQuoteRejections from './fixtures/curated/fxquote-rejections.json';

/**
 * The composed decision (core-knowledge.md §3.2 steps 4-7:
 * `processRecord` -> JWS -> `buildEnvelope` -> schema check), tested through
 * its one public surface (engineering-rules.md §10.3) rather than by
 * re-testing `processRecord`/`verifyJws`/`buildEnvelope` individually again
 * - those already have their own dedicated suites. What this file proves is
 * the *composition and ordering*: a skip from any stage short-circuits
 * correctly, and the reasons/details cross each stage boundary unchanged.
 */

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

const RSA_MODULUS_LENGTH = 2048;
const generateKeypair = (): { publicKeyPem: string; privateKeyPem: string } => {
  const { publicKey, privateKey } = generateKeyPairSync('rsa', { modulusLength: RSA_MODULUS_LENGTH });
  return {
    publicKeyPem: publicKey.export({ type: 'pkcs1', format: 'pem' }).toString(),
    privateKeyPem: privateKey.export({ type: 'pkcs1', format: 'pem' }).toString(),
  };
};

/** Identical construction to `jws-verification.service.test.ts` - see that file for why this two-field shape, not a compact JWS string. */
const signFspiopHeader = (body: Record<string, unknown>, dfspId: string, privateKeyPem: string): string => {
  const protectedHeader = Buffer.from(JSON.stringify({ alg: 'RS256', 'FSPIOP-Source': dfspId }), 'utf8').toString('base64url');
  const payload = Buffer.from(JSON.stringify(body), 'utf8').toString('base64url');
  const signature = cryptoSign('RSA-SHA256', Buffer.from(`${protectedHeader}.${payload}`, 'ascii'), privateKeyPem).toString('base64url');
  return JSON.stringify({ signature, protectedHeader });
};

const withGenuineSignature = (record: AuditRecordBody, dfspId: string, privateKeyPem: string): AuditRecordBody => {
  const body = selectPayload(record);
  if (body === undefined) throw new Error('fixture has no body - update the test, not the code');
  return {
    ...record,
    content: {
      ...record.content,
      headers: { ...record.content.headers, 'fspiop-source': dfspId, 'fspiop-signature': signFspiopHeader(body, dfspId, privateKeyPem) },
    },
  };
};

const buildKeyStore = (keys: Record<string, string>): PublicKeyStore => ({
  getKey: (dfspId) => (dfspId in keys ? { outcome: 'found', publicKeyPem: keys[dfspId] as string } : { outcome: 'not-found' }),
});

const baseDeps = (keyStore: PublicKeyStore) => ({ keyStore, correlationId: 'test-correlation-id', timestamp: '2026-01-01T00:00:00.000Z' });

describe('buildEnvelopeFromKafkaValue - the composed Phase 2 + Phase 3 decision', () => {
  it('a genuinely valid record forwards a schema-valid envelope (the full happy path, no stage mocked)', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem })));

    expect(result.outcome).toBe('forwarded');
    if (result.outcome !== 'forwarded') throw new Error('unreachable');
    expect(result.envelope.eventType).toBe('QUOTE');
    expect(result.envelope.correlationId).toBe('test-correlation-id');
  });

  it('a Phase 2 skip (unreadable) short-circuits before JWS or envelope construction ever run - the reason/detail pass through unchanged', () => {
    const result = buildEnvelopeFromKafkaValue(null, baseDeps(buildKeyStore({})));

    expect(result).toEqual({ outcome: 'skipped', reason: 'unreadable', detail: expect.any(String) });
  });

  it('a Phase 2 skip (fx-quote-rejected) also short-circuits before JWS runs', () => {
    const first = fxRejections[0];
    if (first === undefined) throw new Error('fixture is empty');

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(first.value.payload), baseDeps(buildKeyStore({})));

    expect(result).toEqual({ outcome: 'skipped', reason: 'fx-quote-rejected' });
  });

  it('a missing FSPIOP-Signature header is surfaced as its own skip reason, never reaching envelope construction', () => {
    const record = findRecord(cases, 'postQuotes', 'start');
    const stripped: AuditRecordBody = {
      ...record,
      content: { ...record.content, headers: { ...record.content.headers, 'fspiop-signature': undefined } },
    };

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(stripped), baseDeps(buildKeyStore({})));

    expect(result).toEqual({ outcome: 'skipped', reason: 'missing-signature' });
  });

  it("a key-source outage is surfaced distinctly from an invalid signature, with the store's own reason carried through", () => {
    const { privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);
    const brokenStore: PublicKeyStore = { getKey: () => ({ outcome: 'unavailable', reason: 'directory unreadable' }) };

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(brokenStore));

    expect(result).toEqual({ outcome: 'skipped', reason: 'key-source-unavailable', detail: 'directory unreadable' });
  });

  it('an invalid signature (no registered key) is surfaced with its own reason and a detail naming why', () => {
    const { privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(buildKeyStore({})));

    expect(result).toEqual({ outcome: 'skipped', reason: 'invalid-signature', detail: expect.stringContaining('test-dfsp') });
  });

  it('a signature that verifies but leaves envelope construction incomplete (missing fspiop-destination) is surfaced as incomplete-envelope, not silently forwarded', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const signed = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);
    const noDestination: AuditRecordBody = {
      ...signed,
      content: { ...signed.content, headers: { ...signed.content.headers, 'fspiop-destination': undefined } },
    };

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(noDestination), baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem })));

    expect(result).toEqual({ outcome: 'skipped', reason: 'incomplete-envelope', detail: expect.stringContaining('fspiop-destination') });
  });

  it("a schema-invalid envelope is caught by the defensive backstop check and never forwarded - forced via a spy, since buildEnvelope's own completeness check makes this otherwise unreachable", () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);
    const validateSpy = jest
      .spyOn(envelopeSchemaValidatorService, 'validateEnvelopeSchema')
      .mockReturnValueOnce({ valid: false, errors: [] });

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem })));

    expect(result).toEqual({ outcome: 'skipped', reason: 'invalid-envelope-schema', detail: expect.any(String) });
    validateSpy.mockRestore();
  });
});
