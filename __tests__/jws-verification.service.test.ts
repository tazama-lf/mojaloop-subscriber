// SPDX-License-Identifier: Apache-2.0
import { generateKeyPairSync, sign as cryptoSign } from 'node:crypto';
import { verifyJws } from '../src/services/jws-verification.service';
import { selectPayload } from '../src/services/payload-selection.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { JwsAlgorithm, PublicKeyStore } from '../src/interfaces/jws.interface';
import classificationCases from './fixtures/curated/classification-cases.json';

/**
 * Genuine cryptographic verification, tested against genuine cryptography -
 * `plan.md` §6's own instruction ("build against locally re-signed
 * fixtures - take real capture bodies, sign with a generated keypair,
 * register that key, verify") applied at the unit level, not only the live
 * harness. The record and its `body` are real capture data
 * (`classification-cases.json`); only the `fspiop-signature` header is
 * self-produced, because that is precisely the thing no capture on file can
 * supply a verifiable one of (`continue - before phase 3.md` §8;
 * `plan.md` §13.1/§14 Q1 - no real DFSP key is available to verify against).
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

const NODE_ALGORITHM: Readonly<Record<JwsAlgorithm, string>> = { RS256: 'RSA-SHA256', RS384: 'RSA-SHA384', RS512: 'RSA-SHA512' };
const RSA_MODULUS_LENGTH = 2048;

const generateKeypair = (): { publicKeyPem: string; privateKeyPem: string } => {
  const { publicKey, privateKey } = generateKeyPairSync('rsa', { modulusLength: RSA_MODULUS_LENGTH });
  return {
    publicKeyPem: publicKey.export({ type: 'pkcs1', format: 'pem' }).toString(),
    privateKeyPem: privateKey.export({ type: 'pkcs1', format: 'pem' }).toString(),
  };
};

/**
 * Reproduces exactly what `verifyJws` reconstructs (its own module comment):
 * the wire shape is `{signature, protectedHeader}`, both base64url, and the
 * signing input is `base64url(protectedHeader) + "." + base64url(payload)`
 * where `payload` is `JSON.stringify(body)` - never a three-part compact
 * JWS string.
 */
const signFspiopHeader = (body: Record<string, unknown>, dfspId: string, privateKeyPem: string, alg: JwsAlgorithm = 'RS256'): string => {
  const protectedHeader = Buffer.from(JSON.stringify({ alg, 'FSPIOP-Source': dfspId }), 'utf8').toString('base64url');
  const payload = Buffer.from(JSON.stringify(body), 'utf8').toString('base64url');
  const signature = cryptoSign(NODE_ALGORITHM[alg], Buffer.from(`${protectedHeader}.${payload}`, 'ascii'), privateKeyPem).toString(
    'base64url',
  );
  return JSON.stringify({ signature, protectedHeader });
};

const withSignature = (record: AuditRecordBody, dfspId: string, signatureHeader: string): AuditRecordBody => ({
  ...record,
  content: { ...record.content, headers: { ...record.content.headers, 'fspiop-source': dfspId, 'fspiop-signature': signatureHeader } },
});

const buildKeyStore = (keys: Record<string, string>): PublicKeyStore => ({
  getKey: (dfspId) => (dfspId in keys ? { outcome: 'found', publicKeyPem: keys[dfspId] as string } : { outcome: 'not-found' }),
});

describe('verifyJws - real RS256/384/512 verification (US-MLA-05)', () => {
  const record = findRecord(cases, 'postQuotes', 'start');
  const body = selectPayload(record);
  if (body === undefined) throw new Error('fixture has no body - update the test, not the code');

  it.each(['RS256', 'RS384', 'RS512'] as const)('a genuinely valid %s signature verifies', (alg) => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(body, 'test-dfsp', privateKeyPem, alg));

    const result = verifyJws(signed, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

    expect(result).toEqual({ outcome: 'valid' });
  });

  it('a tampered body fails verification distinctly, without throwing (US-MLA-05 AC: "tampered body")', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(body, 'test-dfsp', privateKeyPem));

    const result = verifyJws(signed, { ...body, amount: 'tampered' }, buildKeyStore({ 'test-dfsp': publicKeyPem }));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('does not match') });
  });

  it("a signature verified against the wrong DFSP's key fails (key mismatch, US-MLA-05 AC)", () => {
    const signer = generateKeypair();
    const impostor = generateKeypair();
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(body, 'test-dfsp', signer.privateKeyPem));

    const result = verifyJws(signed, body, buildKeyStore({ 'test-dfsp': impostor.publicKeyPem }));

    expect(result.outcome).toBe('invalid-signature');
  });

  it('a missing FSPIOP-Signature header is reported distinctly, not as an invalid one (US-MLA-05 AC)', () => {
    const stripped: AuditRecordBody = {
      ...record,
      content: { ...record.content, headers: { ...record.content.headers, 'fspiop-signature': undefined } },
    };

    const result = verifyJws(stripped, body, buildKeyStore({}));

    expect(result).toEqual({ outcome: 'missing-signature' });
  });

  it('a header that is not the {signature, protectedHeader} JSON shape reads as missing, not invalid - the real wire shape (jws.interface.ts) is verified, not assumed', () => {
    const malformed: AuditRecordBody = {
      ...record,
      content: { ...record.content, headers: { ...record.content.headers, 'fspiop-signature': 'not-json-at-all' } },
    };

    expect(verifyJws(malformed, body, buildKeyStore({}))).toEqual({ outcome: 'missing-signature' });
  });

  it('a JSON header missing the protectedHeader field also reads as missing', () => {
    const malformed: AuditRecordBody = {
      ...record,
      content: { ...record.content, headers: { ...record.content.headers, 'fspiop-signature': JSON.stringify({ signature: 'abc' }) } },
    };

    expect(verifyJws(malformed, body, buildKeyStore({}))).toEqual({ outcome: 'missing-signature' });
  });

  it("a key-source outage is distinguishable from a genuine signature failure (US-MLA-05's own named risk)", () => {
    const { privateKeyPem } = generateKeypair();
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(body, 'test-dfsp', privateKeyPem));
    const brokenStore: PublicKeyStore = { getKey: () => ({ outcome: 'unavailable', reason: 'directory unreadable' }) };

    const result = verifyJws(signed, body, brokenStore);

    expect(result).toEqual({ outcome: 'key-unavailable', reason: 'directory unreadable' });
  });

  it('no registered key for the sending DFSP fails as invalid-signature, naming the DFSP', () => {
    const { privateKeyPem } = generateKeypair();
    const signed = withSignature(record, 'unregistered-dfsp', signFspiopHeader(body, 'unregistered-dfsp', privateKeyPem));

    const result = verifyJws(signed, body, buildKeyStore({}));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('unregistered-dfsp') });
  });

  it('no fspiop-source header at all fails as invalid-signature - there is no DFSP to resolve a key against', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(body, 'test-dfsp', privateKeyPem));
    const noSource: AuditRecordBody = {
      ...signed,
      content: { ...signed.content, headers: { ...signed.content.headers, 'fspiop-source': undefined } },
    };

    const result = verifyJws(noSource, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('fspiop-source') });
  });

  it('a protectedHeader that is not valid base64url JSON fails cleanly, not with a thrown exception', () => {
    const { publicKeyPem } = generateKeypair();
    const badHeader = JSON.stringify({ signature: 'x', protectedHeader: 'not-valid-base64url-json' });
    const signed = withSignature(record, 'test-dfsp', badHeader);

    const result = verifyJws(signed, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('protectedHeader') });
  });

  it('a protectedHeader that decodes to valid JSON but has no string alg field fails cleanly (a well-formed-but-wrong shape, distinct from malformed base64/JSON)', () => {
    const { publicKeyPem } = generateKeypair();
    const protectedHeader = Buffer.from(JSON.stringify({ 'FSPIOP-Source': 'test-dfsp' }), 'utf8').toString('base64url');
    const signed = withSignature(record, 'test-dfsp', JSON.stringify({ signature: 'x', protectedHeader }));

    const result = verifyJws(signed, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('protectedHeader') });
  });

  it('an unsupported alg (not RS256/384/512) is rejected explicitly, never silently attempted', () => {
    const { publicKeyPem } = generateKeypair();
    const protectedHeader = Buffer.from(JSON.stringify({ alg: 'HS256', 'FSPIOP-Source': 'test-dfsp' }), 'utf8').toString('base64url');
    const signed = withSignature(record, 'test-dfsp', JSON.stringify({ signature: 'x', protectedHeader }));

    const result = verifyJws(signed, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('HS256') });
  });

  it('a malformed public key makes crypto.verify throw, and that is reported as invalid-signature rather than escaping the function', () => {
    const { privateKeyPem } = generateKeypair();
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(body, 'test-dfsp', privateKeyPem));

    const result = verifyJws(signed, body, buildKeyStore({ 'test-dfsp': 'not-a-real-pem-key' }));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('verification threw') });
  });
});
