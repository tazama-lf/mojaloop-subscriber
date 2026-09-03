// SPDX-License-Identifier: Apache-2.0
import { verify as cryptoVerify } from 'node:crypto';
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { FspiopSignatureHeader, JwsAlgorithm, ProtectedHeader, PublicKeyStore } from '../interfaces/jws.interface';

/**
 * Real cryptographic JWS verification (US-MLA-05; core-knowledge.md §3.3).
 * No JWS/JOSE library is used - Node's built-in `crypto.verify` covers
 * RS256/384/512 directly (`continue - before phase 3.md` §8: no dependency
 * already existed and there is no POC precedent to port, since the POC only
 * ever checked header *presence*).
 *
 * **What this verifies against, and why - the byte-exactness question
 * `continue - before phase 3.md` §8 names as this phase's first trap.** The
 * wire shape (`jws.interface.ts`'s doc comment) is Mojaloop's two-field
 * `{signature, protectedHeader}` form, not a three-part compact JWS string -
 * the signing input is `base64url(protectedHeader) + "." +
 * base64url(payload)`, and `payload` is never carried in the header. This
 * verifies against `JSON.stringify(body)`, where `body` is the *same* value
 * `selectPayload` (D6) already chose and the envelope already carries - the
 * FSPIOP form the DFSP actually sent, not `content.payload` (Mojaloop's own
 * internal ISO 20022 transform, confirmed a *different* shape for
 * quote-family records in `payload-selection.service.ts`'s module comment).
 * **This is empirically self-consistent** - verified directly against
 * `raw_export_500.json`: `value.rawPayload` (the capture's own claimed raw
 * bytes) decodes to a string byte-identical to `JSON.stringify(value.payload)`
 * for the sampled record, meaning the audit pipeline itself only ever held a
 * parsed-then-restringified body, never the original wire bytes independently.
 * **What it does NOT prove:** that `JSON.stringify(body)` reproduces the
 * exact bytes a *genuine* DFSP signed - V8's key-insertion-order stringify
 * happens to match a JSON-parsed-then-restored object here, but a real DFSP
 * request could differ in whitespace, key order, or number formatting in a
 * way this can never detect without the original bytes. This is exactly why
 * `plan.md` §13.1/§14 Q1 keeps genuine-signature verification blocked on
 * COMESA providing real keys - this mechanism is proven correct against
 * fixtures this codebase signs itself (`tools/dfsp-keys`,
 * `tools/capture-feeder`'s `--resign`), never claimed proven against a real
 * DFSP signature.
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

/**
 * Step 1 (US-MLA-05 Method): "read the `FSPIOP-Signature` header ... before
 * any decoding or field extraction changes the body." Confirmed zero
 * exceptions across every canonical record with a signature: always
 * lowercase `fspiop-signature`, never a case variant (unlike `content.payload`
 * fields, which do vary by record family) - no case-insensitive lookup is
 * needed here.
 */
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
 * US-MLA-05 Method steps 2-3: look up the sending DFSP's key, then verify.
 * `dfspId` is read from `content.headers['fspiop-source']` - the same
 * transport-level header the envelope's own `fspiop-source` field sources
 * from (`envelope-builder.service.ts`) - never from inside `protectedHeader`,
 * which is unverified input at this point and must not be trusted to name
 * its own signer.
 *
 * **Ordering matches US-MLA-05 Method exactly:** missing header first (step
 * 1 can fail before any lookup happens), then key-source outage (step 2,
 * distinguished from every later failure per this story's own named risk),
 * then a malformed/unsupported header shape, then the cryptographic check
 * itself (step 3-4).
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
    // A malformed key or signature (wrong length, wrong DER shape) throws
    // from `crypto.verify` rather than returning `false` - both mean "does
    // not verify", so both are the same outcome to this function's caller.
    return { outcome: 'invalid-signature', reason: `verification threw: ${err instanceof Error ? err.message : String(err)}` };
  }

  return valid ? { outcome: 'valid' } : { outcome: 'invalid-signature', reason: 'signature does not match body/key' };
};
