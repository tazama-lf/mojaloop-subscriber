// SPDX-License-Identifier: Apache-2.0

/**
 * The `FSPIOP-Signature` header's real wire shape (US-MLA-05; core-knowledge.md
 * §3.3). Verified directly against every one of the 286 signed records in
 * `raw_export_500.json`, zero exceptions: **not** a three-part JWS compact
 * string, but this two-field JSON object - `signature` and `protectedHeader`,
 * both RFC 4648 §5 base64url (`-`/`_`, no padding), confirmed by scanning
 * every signature/protectedHeader pair for `+`/`/`/`=` (none) and `-`/`_`
 * (present on all 286). `protectedHeader` decodes to
 * `{alg, "FSPIOP-URI", "FSPIOP-HTTP-Method", "FSPIOP-Source",
 * "FSPIOP-Destination", "Date"}`. The JWS signing input this verifies is the
 * standard compact-serialization one - `base64url(protectedHeader) + "." +
 * base64url(payload)` - just delivered as two named fields instead of a
 * dot-joined string, and with `payload` itself not carried in the header at
 * all (it is the event body already selected by `selectPayload`,
 * D6) - see `jws-verification.service.ts`'s module comment for why *that*
 * body, not `content.payload`, is the one this verifies against.
 */
export interface FspiopSignatureHeader {
  signature: string;
  protectedHeader: string;
}

/** The only three names US-MLA-05 lists. Node's `crypto.verify` algorithm identifiers are derived from these, never hardcoded at the call site. */
export type JwsAlgorithm = 'RS256' | 'RS384' | 'RS512';

/** Decoded `protectedHeader` JSON. Only `alg` is read; the rest are carried for completeness/debugging, never re-derived from them. */
export interface ProtectedHeader {
  alg: string;
  [key: string]: unknown;
}

/**
 * The public-key lookup port (US-MLA-05: "configurable... does not require a
 * service restart to add a new key", and "a key-source outage must be
 * distinguishable from a genuine signature failure"). Three outcomes, not a
 * bare `string | undefined` - collapsing "this DFSP has no registered key"
 * and "the key store itself is unreachable" into the same `undefined` is
 * exactly the failure mode this story names: an outage would otherwise log
 * identically to every event having a genuinely invalid signature.
 */
export type PublicKeyLookupResult =
  | { readonly outcome: 'found'; readonly publicKeyPem: string }
  | { readonly outcome: 'not-found' }
  | { readonly outcome: 'unavailable'; readonly reason: string };

export interface PublicKeyStore {
  getKey: (dfspId: string) => PublicKeyLookupResult;
}
