// SPDX-License-Identifier: Apache-2.0
import { sign as cryptoSign } from 'node:crypto';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { selectPayload } from '../../src/services/payload-selection.service';
import type { AuditRecordBody } from '../../src/interfaces/audit-record.interface';

/**
 * `--resign` / `--tamper-body` — the two scenario transforms `plan.md` §6's
 * own instruction names ("build against locally re-signed fixtures ... A
 * locally re-signed record verifies; the same record with a tampered body
 * fails"). Reuses `selectPayload` (D6) directly rather than reimplementing
 * it, so the bytes signed here are provably the same bytes
 * `jws-verification.service.ts` verifies against - both read
 * `content.transformedPayload ?? content.payload` off the identical typed
 * shape.
 */

const NODE_ALGORITHM = 'RSA-SHA256';
const JWS_ALG = 'RS256';
const PRIVATE_KEY_DIR = path.join(__dirname, '..', 'dfsp-keys', 'private');

const loadPrivateKey = (dfspId: string): string => {
  const keyPath = path.join(PRIVATE_KEY_DIR, `${dfspId}.key`);
  try {
    return readFileSync(keyPath, 'utf8');
  } catch {
    throw new Error(`--resign: no private key for "${dfspId}" at ${keyPath} - run "npm run keys:generate -- ${dfspId}" first`);
  }
};

/**
 * Signs as the record's own `fspiop-source` DFSP - a private key for that
 * exact id must already exist under `tools/dfsp-keys/private`
 * (`generate-keys.ts`). Produces the same two-field `{signature,
 * protectedHeader}` wire shape `jws-verification.service.ts` expects
 * (`jws.interface.ts`'s doc comment) - never a three-part compact JWS
 * string.
 */
/**
 * Whether `resignPayload` would succeed on this record, asked **before**
 * calling it rather than by catching what it throws (engineering-rules.md
 * §6.2 - never turn a failure into control flow via `catch`). The two
 * conditions below are exactly the two `resignPayload` throws on, in the
 * same order, so a change to one without the other is a compile-visible
 * edit rather than a silent drift.
 *
 * **Why this predicate exists at all.** `--resign` was built in Phase 3 for
 * naming two or three indices by hand, where a record that cannot be signed
 * is a typo worth aborting on. Phase 7's load test re-signs a whole capture
 * (`--resign 0-499`), and 214 of the 500 records there genuinely cannot be
 * signed - 148 carry no body at all (every one an `egress` record, dropped
 * by canonical selection long before JWS verification runs) and 66 carry no
 * `fspiop-source`. Aborting the feed on those would make a full-capture
 * re-sign impossible, while signing them is not merely unnecessary but
 * meaningless: none of them ever reaches the signature check.
 */
export const isResignable = (payload: AuditRecordBody): boolean =>
  payload.content.headers['fspiop-source'] !== undefined && selectPayload(payload) !== undefined;

export const resignPayload = (payload: AuditRecordBody): AuditRecordBody => {
  const dfspId = payload.content.headers['fspiop-source'];
  if (dfspId === undefined) {
    throw new Error('--resign: record has no fspiop-source header to sign as');
  }
  const body = selectPayload(payload);
  if (body === undefined) {
    throw new Error('--resign: record has no body to sign (selectPayload returned undefined)');
  }

  const privateKeyPem = loadPrivateKey(dfspId);
  // Bakes in the four bound claims (qa-review-findings.md F-04) from the record's own transport headers/tags,
  // exactly as a genuine DFSP signature would - omitted where the record itself carries no value for that field
  // (prepareTransfer/prepareFxTransfer have no httpPath tag), rather than signing a claim the record cannot back.
  const { httpMethod, httpPath } = payload.metadata.trace.tags;
  const destination = payload.content.headers['fspiop-destination'];
  const claims: Record<string, unknown> = {
    alg: JWS_ALG,
    'FSPIOP-Source': dfspId,
    ...(destination === undefined ? {} : { 'FSPIOP-Destination': destination }),
    ...(httpMethod === undefined ? {} : { 'FSPIOP-HTTP-Method': httpMethod.toUpperCase() }),
    ...(httpPath === undefined ? {} : { 'FSPIOP-URI': httpPath }),
  };
  const protectedHeader = Buffer.from(JSON.stringify(claims), 'utf8').toString('base64url');
  const payloadB64Url = Buffer.from(JSON.stringify(body), 'utf8').toString('base64url');
  const signature = cryptoSign(NODE_ALGORITHM, Buffer.from(`${protectedHeader}.${payloadB64Url}`, 'ascii'), privateKeyPem).toString(
    'base64url',
  );

  return {
    ...payload,
    content: {
      ...payload.content,
      headers: { ...payload.content.headers, 'fspiop-signature': JSON.stringify({ signature, protectedHeader }) },
    },
  };
};

/**
 * Mutates whichever field `selectPayload` would read (D6) by adding a
 * marker field - never rewriting an existing one, so this works identically
 * across every event type's body shape without having to know its fields.
 * Applied **after** `resignPayload` in `build-message.ts` so the signature
 * being tested against is the one computed over the pre-tamper body, the
 * realistic "signed, then altered in transit" shape US-MLA-05's own AC
 * describes.
 */
export const tamperPayload = (payload: AuditRecordBody): AuditRecordBody => {
  const usesTransformed = payload.content.transformedPayload !== undefined;
  const original = usesTransformed ? payload.content.transformedPayload : payload.content.payload;
  if (original === undefined) {
    throw new Error('--tamper-body: record has no body to tamper (selectPayload would return undefined)');
  }

  const tampered = { ...original, __tamperedBy: 'capture-feeder --tamper-body' };
  return {
    ...payload,
    content: usesTransformed ? { ...payload.content, transformedPayload: tampered } : { ...payload.content, payload: tampered },
  };
};
