// SPDX-License-Identifier: Apache-2.0
import { generateKeyPairSync, sign as cryptoSign } from 'node:crypto';
import { buildEnvelopeFromKafkaValue } from '../src/services/envelope-pipeline.service';
import * as envelopeSchemaValidatorService from '../src/services/envelope-schema-validator.service';
import { selectPayload } from '../src/services/payload-selection.service';
import { TOKEN_PREFIX } from '../src/services/tokenization.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { PublicKeyStore } from '../src/interfaces/jws.interface';
import type { PiiSecretStore } from '../src/interfaces/pii.interface';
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

/**
 * Identical construction to `jws-verification.service.test.ts` - see that
 * file for why this two-field shape, not a compact JWS string. Also bakes
 * in the four bound claims (qa-review-findings.md F-04) from `record`
 * itself, exactly as that file does, so a record signed here passes
 * `checkBoundClaims` by construction rather than being caught by the very
 * check this suite's other tests are not about.
 */
const signFspiopHeader = (record: AuditRecordBody, body: Record<string, unknown>, dfspId: string, privateKeyPem: string): string => {
  const { httpMethod, httpPath } = record.metadata.trace.tags;
  const claims: Record<string, unknown> = {
    alg: 'RS256',
    'FSPIOP-Source': dfspId,
    ...(record.content.headers['fspiop-destination'] === undefined
      ? {}
      : { 'FSPIOP-Destination': record.content.headers['fspiop-destination'] }),
    ...(httpMethod === undefined ? {} : { 'FSPIOP-HTTP-Method': httpMethod.toUpperCase() }),
    ...(httpPath === undefined ? {} : { 'FSPIOP-URI': httpPath }),
  };
  const protectedHeader = Buffer.from(JSON.stringify(claims), 'utf8').toString('base64url');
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
      headers: {
        ...record.content.headers,
        'fspiop-source': dfspId,
        'fspiop-signature': signFspiopHeader(record, body, dfspId, privateKeyPem),
      },
    },
  };
};

const buildKeyStore = (keys: Record<string, string>): PublicKeyStore => ({
  getKey: (dfspId) => (dfspId in keys ? { outcome: 'found', publicKeyPem: keys[dfspId] as string } : { outcome: 'not-found' }),
});

const PII_SECRET = Buffer.from('test-pii-secret');
/**
 * `secret` is deliberately a required parameter, not a defaulted one - a
 * default of `= PII_SECRET` here would silently substitute the real secret
 * whenever a caller passes `buildSecretStore(undefined)` to build the
 * *unavailable* case, since a JS default parameter fires on an explicit
 * `undefined` argument exactly as it does on an omitted one. Caught by this
 * file's own "unavailable PII secret" test actually forwarding an envelope
 * instead of skipping, the first time this was written with a default.
 */
const buildSecretStore = (secret: Buffer | undefined): PiiSecretStore => ({
  getSecret: () =>
    secret === undefined ? { outcome: 'unavailable', reason: 'test: secret not configured' } : { outcome: 'available', secret },
});

const baseDeps = (keyStore: PublicKeyStore, secretStore: PiiSecretStore = buildSecretStore(PII_SECRET)) => ({
  keyStore,
  secretStore,
  correlationId: 'test-correlation-id',
  timestamp: '2026-01-01T00:00:00.000Z',
  jwsValidationDisabled: false,
});

describe('buildEnvelopeFromKafkaValue - the composed Phase 2 + Phase 3 + Phase 4 decision', () => {
  it('a genuinely valid record forwards a schema-valid envelope (the full happy path, no stage mocked)', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem })));

    expect(result.outcome).toBe('forwarded');
    if (result.outcome !== 'forwarded') throw new Error('unreachable');
    expect(result.envelope.eventType).toBe('QUOTE');
    expect(result.envelope.correlationId).toBe('test-correlation-id');
  });

  /**
   * **The ordering proof (core-knowledge.md §3.2 step 5 before step 6; N3;
   * `continue - before phase 4.md` §4's checklist item).** The signature
   * here is computed over the record's real, untokenized body
   * (`signFspiopHeader` above, exactly as a genuine DFSP would sign it).
   * If tokenization ever ran *before* signature verification, `verifyJws`
   * would be checking that signature against an already-tokenized body -
   * different bytes than what was actually signed - and verification would
   * fail every time. This test passing at all is only possible because
   * `verifyJws` saw the original bytes; the envelope carrying tokenized
   * fields on top of that proves tokenization *also* ran, strictly
   * afterward. A reordering of the two calls in
   * `envelope-pipeline.service.ts` breaks this test - it does not merely
   * fail to cover the new behaviour.
   */
  it('a genuinely signed record still verifies AND ends up with tokenized party-identity fields - proof that tokenization runs strictly after signature validation, not before', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);
    const originalBody = selectPayload(record) as Record<string, unknown>;
    const originalPayer = originalBody.payer as Record<string, unknown>;
    const originalPartyIdentifier = (originalPayer.partyIdInfo as Record<string, unknown>).partyIdentifier;

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem })));

    expect(result.outcome).toBe('forwarded');
    if (result.outcome !== 'forwarded') throw new Error('unreachable');
    const payer = result.envelope.body.payer as Record<string, unknown>;
    const payee = result.envelope.body.payee as Record<string, unknown>;
    expect((payer.partyIdInfo as Record<string, unknown>).partyIdentifier).toMatch(new RegExp(`^${TOKEN_PREFIX}`));
    expect((payer.partyIdInfo as Record<string, unknown>).partyIdentifier).not.toBe(originalPartyIdentifier);
    expect((payee.partyIdInfo as Record<string, unknown>).partyIdentifier).toMatch(new RegExp(`^${TOKEN_PREFIX}`));
    expect((payer.personalInfo as Record<string, unknown>).complexName).toMatch(new RegExp(`^${TOKEN_PREFIX}`));
    // The transaction amount reached the envelope in clear, untouched by tokenization.
    expect(result.envelope.body.amount).toEqual(originalBody.amount);
  });

  /**
   * **The reordering-would-break-this half of the proof.** A broken secret
   * store that throws if consulted, paired with a *bad* signature: if
   * `tokenizeBody` were ever moved ahead of `verifyJws`, this test would
   * throw instead of returning `invalid-signature`, because tokenization
   * would be attempted on an event whose signature was never actually
   * checked. The correct ordering means the secret store is never reached
   * at all once a signature has already failed.
   */
  it('an invalid signature short-circuits before tokenization is even attempted - a broken secret store is never consulted', () => {
    const { publicKeyPem } = generateKeypair();
    const { privateKeyPem: wrongPrivateKey } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', wrongPrivateKey);
    const explodingSecretStore: PiiSecretStore = {
      getSecret: () => {
        throw new Error('tokenization must never be attempted before a valid signature is confirmed');
      },
    };

    const result = buildEnvelopeFromKafkaValue(
      JSON.stringify(record),
      baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem }), explodingSecretStore),
    );

    expect(result).toEqual({ outcome: 'skipped', reason: 'invalid-signature', detail: expect.any(String), eventType: 'QUOTE' });
  });

  it('a valid signature with an unavailable PII secret is skipped, fail-closed - never forwarded with raw PII (plan.md §7.1 #1)', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);

    const result = buildEnvelopeFromKafkaValue(
      JSON.stringify(record),
      baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem }), buildSecretStore(undefined)),
    );

    expect(result).toEqual({ outcome: 'skipped', reason: 'pii-secret-unavailable', detail: expect.any(String), eventType: 'QUOTE' });
  });

  it('a TRANSFER record forwards with its body completely unaffected by tokenization - nothing in it is on the Fields-to-Tokenize table', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'prepareTransfer', 'start'), 'test-dfsp', privateKeyPem);
    const originalBody = selectPayload(record) as Record<string, unknown>;

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem })));

    expect(result.outcome).toBe('forwarded');
    if (result.outcome !== 'forwarded') throw new Error('unreachable');
    expect(result.envelope.body).toEqual(originalBody);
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

    expect(result).toEqual({ outcome: 'skipped', reason: 'missing-signature', eventType: 'QUOTE' });
  });

  it('JWS_VALIDATION_DISABLED forwards a record with no signature at all, skipping verifyJws entirely', () => {
    const record = findRecord(cases, 'postQuotes', 'start');
    const stripped: AuditRecordBody = {
      ...record,
      content: { ...record.content, headers: { ...record.content.headers, 'fspiop-signature': undefined } },
    };

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(stripped), {
      ...baseDeps(buildKeyStore({})),
      jwsValidationDisabled: true,
    });

    expect(result.outcome).toBe('forwarded');
  });

  it("a key-source outage is surfaced distinctly from an invalid signature, with the store's own reason carried through", () => {
    const { privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);
    const brokenStore: PublicKeyStore = { getKey: () => ({ outcome: 'unavailable', reason: 'directory unreadable' }) };

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(brokenStore));

    expect(result).toEqual({ outcome: 'skipped', reason: 'key-source-unavailable', detail: 'directory unreadable', eventType: 'QUOTE' });
  });

  it('an invalid signature (no registered key) is surfaced with its own reason and a detail naming why', () => {
    const { privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(buildKeyStore({})));

    expect(result).toEqual({
      outcome: 'skipped',
      reason: 'invalid-signature',
      detail: expect.stringContaining('test-dfsp'),
      eventType: 'QUOTE',
    });
  });

  it('a signature that verifies but leaves envelope construction incomplete (missing fspiop-destination) is surfaced as incomplete-envelope, not silently forwarded', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    // Strip the destination BEFORE signing (qa-review-findings.md F-04), not after: a record that consistently
    // never carried a destination is genuinely incomplete data; a record whose destination was signed then
    // stripped afterward is exactly the substitution F-04 exists to catch, and is covered by its own test suite
    // (jws-verification.service.test.ts's "bound claims" describe block), not this one.
    const base = findRecord(cases, 'postQuotes', 'start');
    const withoutDestination: AuditRecordBody = {
      ...base,
      content: { ...base.content, headers: { ...base.content.headers, 'fspiop-destination': undefined } },
    };
    const noDestination = withGenuineSignature(withoutDestination, 'test-dfsp', privateKeyPem);

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(noDestination), baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem })));

    expect(result).toEqual({
      outcome: 'skipped',
      reason: 'incomplete-envelope',
      detail: expect.stringContaining('fspiop-destination'),
      eventType: 'QUOTE',
    });
  });

  it("a schema-invalid envelope is caught by the defensive backstop check and never forwarded - forced via a spy, since buildEnvelope's own completeness check makes this otherwise unreachable", () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const record = withGenuineSignature(findRecord(cases, 'postQuotes', 'start'), 'test-dfsp', privateKeyPem);
    const validateSpy = jest
      .spyOn(envelopeSchemaValidatorService, 'validateEnvelopeSchema')
      .mockReturnValueOnce({ valid: false, errors: [] });

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(buildKeyStore({ 'test-dfsp': publicKeyPem })));

    expect(result).toEqual({ outcome: 'skipped', reason: 'invalid-envelope-schema', detail: expect.any(String), eventType: 'QUOTE' });
    validateSpy.mockRestore();
  });
});
