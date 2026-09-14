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
 *
 * Bakes in all four bound claims (qa-review-findings.md F-04) from the real
 * `record` being signed for - `FSPIOP-Destination` from its transport
 * header, `FSPIOP-HTTP-Method`/`FSPIOP-URI` from its tags where present -
 * exactly as a genuine DFSP signature would, so every test below that signs
 * and verifies without deliberately tampering passes `checkBoundClaims` by
 * construction. `FSPIOP-HTTP-Method` is upper-cased, matching the real
 * capture evidence that the header is upper-case while `tags.httpMethod` is
 * lower-case - this also means every "valid signature" test below already
 * exercises the case-insensitive comparison, not just the mismatch tests
 * that exercise it explicitly.
 */
const signFspiopHeader = (
  record: AuditRecordBody,
  body: Record<string, unknown>,
  dfspId: string,
  privateKeyPem: string,
  alg: JwsAlgorithm = 'RS256',
): string => {
  const { httpMethod, httpPath } = record.metadata.trace.tags;
  const claims: Record<string, unknown> = {
    alg,
    'FSPIOP-Source': dfspId,
    'FSPIOP-Destination': record.content.headers['fspiop-destination'],
    ...(httpMethod === undefined ? {} : { 'FSPIOP-HTTP-Method': httpMethod.toUpperCase() }),
    ...(httpPath === undefined ? {} : { 'FSPIOP-URI': httpPath }),
  };
  const protectedHeader = Buffer.from(JSON.stringify(claims), 'utf8').toString('base64url');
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
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem, alg));

    const result = verifyJws(signed, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

    expect(result).toEqual({ outcome: 'valid' });
  });

  it('a tampered body fails verification distinctly, without throwing (US-MLA-05 AC: "tampered body")', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));

    const result = verifyJws(signed, { ...body, amount: 'tampered' }, buildKeyStore({ 'test-dfsp': publicKeyPem }));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('does not match') });
  });

  it("a signature verified against the wrong DFSP's key fails (key mismatch, US-MLA-05 AC)", () => {
    const signer = generateKeypair();
    const impostor = generateKeypair();
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', signer.privateKeyPem));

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
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));
    const brokenStore: PublicKeyStore = { getKey: () => ({ outcome: 'unavailable', reason: 'directory unreadable' }) };

    const result = verifyJws(signed, body, brokenStore);

    expect(result).toEqual({ outcome: 'key-unavailable', reason: 'directory unreadable' });
  });

  it('no registered key for the sending DFSP fails as invalid-signature, naming the DFSP', () => {
    const { privateKeyPem } = generateKeypair();
    const signed = withSignature(record, 'unregistered-dfsp', signFspiopHeader(record, body, 'unregistered-dfsp', privateKeyPem));

    const result = verifyJws(signed, body, buildKeyStore({}));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('unregistered-dfsp') });
  });

  it('no fspiop-source header at all fails as invalid-signature - there is no DFSP to resolve a key against', () => {
    const { publicKeyPem, privateKeyPem } = generateKeypair();
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));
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
    const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));

    const result = verifyJws(signed, body, buildKeyStore({ 'test-dfsp': 'not-a-real-pem-key' }));

    expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('verification threw') });
  });

  describe('bound claims (qa-review-findings.md F-04: a genuinely valid signature over the body must still fail if its protected-header claims contradict the transport metadata)', () => {
    /**
     * Each test signs correctly (claims baked in by `signFspiopHeader` match
     * the record's real transport headers/tags, so the signature itself
     * stays genuinely valid), then mutates the *transport* side after
     * signing - exactly what the finding describes: a body signed under one
     * set of claims re-presented with different transport metadata. The
     * cryptographic signature never changes; only what it is compared
     * against does.
     */
    it('a destination re-presented under a different fspiop-destination header fails on the bound claim, not as a missing key', () => {
      const { publicKeyPem, privateKeyPem } = generateKeypair();
      const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));
      const retargeted: AuditRecordBody = {
        ...signed,
        content: { ...signed.content, headers: { ...signed.content.headers, 'fspiop-destination': 'a-different-dfsp' } },
      };

      const result = verifyJws(retargeted, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

      expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('FSPIOP-Destination') });
    });

    it('a source re-presented under a different fspiop-source header fails on the bound claim - registering a key for the new source too, so this genuinely exercises the claim check and not merely an unregistered DFSP', () => {
      const { publicKeyPem, privateKeyPem } = generateKeypair();
      const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));
      const resourced: AuditRecordBody = {
        ...signed,
        content: { ...signed.content, headers: { ...signed.content.headers, 'fspiop-source': 'a-different-dfsp' } },
      };

      const result = verifyJws(resourced, body, buildKeyStore({ 'test-dfsp': publicKeyPem, 'a-different-dfsp': publicKeyPem }));

      expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('FSPIOP-Source') });
    });

    it('an HTTP method re-presented under a different tags.httpMethod fails on the bound claim (a POST re-presented as a PUT flips msgType, which this catches)', () => {
      const { publicKeyPem, privateKeyPem } = generateKeypair();
      const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));
      const retagged: AuditRecordBody = {
        ...signed,
        metadata: { ...signed.metadata, trace: { ...signed.metadata.trace, tags: { ...signed.metadata.trace.tags, httpMethod: 'put' } } },
      };

      const result = verifyJws(retagged, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

      expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('FSPIOP-HTTP-Method') });
    });

    it('a URI re-presented under a different tags.httpPath fails on the bound claim', () => {
      const { publicKeyPem, privateKeyPem } = generateKeypair();
      const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));
      const retagged: AuditRecordBody = {
        ...signed,
        metadata: {
          ...signed.metadata,
          trace: { ...signed.metadata.trace, tags: { ...signed.metadata.trace.tags, httpPath: '/fxQuotes' } },
        },
      };

      const result = verifyJws(retagged, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

      expect(result).toEqual({ outcome: 'invalid-signature', reason: expect.stringContaining('FSPIOP-URI') });
    });

    it('the HTTP-method comparison is case-insensitive - the real capture shape (upper-case header claim, lower-case tag) verifies, and so does any other case pairing', () => {
      const { publicKeyPem, privateKeyPem } = generateKeypair();
      const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));
      const mixedCase: AuditRecordBody = {
        ...signed,
        metadata: {
          ...signed.metadata,
          trace: { ...signed.metadata.trace, tags: { ...signed.metadata.trace.tags, httpMethod: 'PoSt' } },
        },
      };

      const result = verifyJws(mixedCase, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

      expect(result).toEqual({ outcome: 'valid' });
    });

    it('a record with no httpPath tag at all (prepareTransfer/prepareFxTransfer shape) is not held to a URI claim it has no tag to check against - the claim is simply not compared', () => {
      const { publicKeyPem, privateKeyPem } = generateKeypair();
      const signed = withSignature(record, 'test-dfsp', signFspiopHeader(record, body, 'test-dfsp', privateKeyPem));
      const noHttpPathTag: AuditRecordBody = {
        ...signed,
        metadata: {
          ...signed.metadata,
          trace: { ...signed.metadata.trace, tags: { ...signed.metadata.trace.tags, httpPath: undefined } },
        },
      };

      const result = verifyJws(noHttpPathTag, body, buildKeyStore({ 'test-dfsp': publicKeyPem }));

      expect(result).toEqual({ outcome: 'valid' });
    });
  });
});
