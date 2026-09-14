// SPDX-License-Identifier: Apache-2.0
import { verify as cryptoVerify } from 'node:crypto';
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { FspiopSignatureHeader, JwsAlgorithm, ProtectedHeader, PublicKeyStore } from '../interfaces/jws.interface';

/**
 * Real cryptographic JWS verification. No JWS/JOSE library - Node's built-in
 * `crypto.verify` covers RS256/384/512 directly.
 *
 * **What this verifies against.** The wire shape (`jws.interface.ts`) is
 * Mojaloop's two-field `{signature, protectedHeader}` form, not a
 * three-part compact JWS string - the signing input is
 * `base64url(protectedHeader) + "." + base64url(payload)`. This verifies
 * against `JSON.stringify(body)`, where `body` is the same value
 * `selectPayload` already chose - the FSPIOP form the DFSP actually sent,
 * never `content.payload` (Mojaloop's own internal ISO 20022 transform).
 *
 * **What this does NOT prove:** that `JSON.stringify(body)` reproduces the
 * exact bytes a genuine DFSP signed - key order/whitespace/number formatting
 * could differ in a way this can never detect without the original wire
 * bytes. This is proven correct against fixtures this codebase signs itself,
 * never against a real DFSP signature.
 */

const ALGORITHM_TO_NODE_NAME: Readonly<Record<JwsAlgorithm, string>> = {
  RS256: 'RSA-SHA256',
  RS384: 'RSA-SHA384',
  RS512: 'RSA-SHA512',
};

export type JwsVerificationResult =
  | { readonly outcome: 'valid' }
  | { readonly outcome: 'missing-signature' }
  | { readonly outcome: 'invalid-signature'; readonly reason: string }
  | { readonly outcome: 'key-unavailable'; readonly reason: string };

/** Reads the `FSPIOP-Signature` header before any decoding or field extraction changes the body. Always lowercase `fspiop-signature` - no case-insensitive lookup needed. */
const extractSignatureHeader = (record: AuditRecordBody): FspiopSignatureHeader | undefined => {
  const raw = record.content.headers['fspiop-signature'];
  if (raw === undefined) return undefined;
  try {
    const parsed: unknown = JSON.parse(raw);
    if (
      typeof parsed === 'object' &&
      parsed !== null &&
      typeof (parsed as Record<string, unknown>).signature === 'string' &&
      typeof (parsed as Record<string, unknown>).protectedHeader === 'string'
    ) {
      return parsed as FspiopSignatureHeader;
    }
    return undefined;
  } catch {
    return undefined;
  }
};

const decodeProtectedHeader = (protectedHeaderB64Url: string): ProtectedHeader | undefined => {
  try {
    const parsed: unknown = JSON.parse(Buffer.from(protectedHeaderB64Url, 'base64url').toString('utf8'));
    if (typeof parsed === 'object' && parsed !== null && typeof (parsed as Record<string, unknown>).alg === 'string') {
      return parsed as ProtectedHeader;
    }
    return undefined;
  } catch {
    return undefined;
  }
};

const isJwsAlgorithm = (alg: string): alg is JwsAlgorithm => alg in ALGORITHM_TO_NODE_NAME;

/**
 * Looks up the sending DFSP's key, then verifies. `dfspId` is read from
 * `content.headers['fspiop-source']` - never from inside `protectedHeader`,
 * which is unverified input at this point and must not be trusted to name
 * its own signer.
 *
 * Ordering: missing header, then key-source outage (distinguished from every
 * later failure), then a malformed/unsupported header shape, then the
 * cryptographic check itself.
 */
export const verifyJws = (record: AuditRecordBody, body: Record<string, unknown>, keyStore: PublicKeyStore): JwsVerificationResult => {
  const header = extractSignatureHeader(record);
  if (header === undefined) {
    return { outcome: 'missing-signature' };
  }

  const dfspId = record.content.headers['fspiop-source'];
  if (dfspId === undefined) {
    return { outcome: 'invalid-signature', reason: 'no fspiop-source header to resolve a public key against' };
  }

  const lookup = keyStore.getKey(dfspId);
  if (lookup.outcome === 'unavailable') {
    return { outcome: 'key-unavailable', reason: lookup.reason };
  }
  if (lookup.outcome === 'not-found') {
    return { outcome: 'invalid-signature', reason: `no registered public key for DFSP "${dfspId}"` };
  }

  const protectedHeader = decodeProtectedHeader(header.protectedHeader);
  if (protectedHeader === undefined) {
    return { outcome: 'invalid-signature', reason: 'protectedHeader is not valid base64url JSON' };
  }
  if (!isJwsAlgorithm(protectedHeader.alg)) {
    return { outcome: 'invalid-signature', reason: `unsupported alg "${protectedHeader.alg}" - only RS256/384/512 are accepted` };
  }

  const signingInput = `${header.protectedHeader}.${Buffer.from(JSON.stringify(body), 'utf8').toString('base64url')}`;
  const signatureBytes = Buffer.from(header.signature, 'base64url');

  let valid: boolean;
  try {
    valid = cryptoVerify(
      ALGORITHM_TO_NODE_NAME[protectedHeader.alg],
      Buffer.from(signingInput, 'ascii'),
      lookup.publicKeyPem,
      signatureBytes,
    );
  } catch (err) {
    // A malformed key or signature throws from `crypto.verify` rather than returning `false` - both mean "does not verify".
    return { outcome: 'invalid-signature', reason: `verification threw: ${err instanceof Error ? err.message : String(err)}` };
  }

  return valid ? { outcome: 'valid' } : { outcome: 'invalid-signature', reason: 'signature does not match body/key' };
};
