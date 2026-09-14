// SPDX-License-Identifier: Apache-2.0

/**
 * The `FSPIOP-Signature` header's real wire shape - not a three-part JWS
 * compact string, but this two-field JSON object, both RFC 4648 §5
 * base64url. `protectedHeader` decodes to `{alg, "FSPIOP-URI",
 * "FSPIOP-HTTP-Method", "FSPIOP-Source", "FSPIOP-Destination", "Date"}`.
 */
export interface FspiopSignatureHeader {
  signature: string;
  protectedHeader: string;
}

/** The only three names this codebase supports. Node's `crypto.verify` algorithm identifiers are derived from these, never hardcoded at the call site. */
export type JwsAlgorithm = 'RS256' | 'RS384' | 'RS512';

/**
 * Decoded `protectedHeader` JSON. `alg` selects the algorithm; the four
 * named claims below are checked against the transport headers/tags the
 * pipeline actually acts on (qa-review-findings.md F-04) - a signature that
 * verifies over claims contradicting the transport metadata is evidence of
 * substitution, not a merely-unread field. `Date` is deliberately not typed
 * or checked here - replay-window enforcement needs a clock-skew policy and
 * a per-DFSP nonce/window store the stories do not specify (a separate
 * story to raise, not folded into this check).
 */
export interface ProtectedHeader {
  alg: string;
  'FSPIOP-Source'?: string;
  'FSPIOP-Destination'?: string;
  'FSPIOP-HTTP-Method'?: string;
  'FSPIOP-URI'?: string;
  [key: string]: unknown;
}

/**
 * The public-key lookup port. Three outcomes, not a bare `string | undefined` -
 * collapsing "no registered key" and "the key store is unreachable" into the
 * same `undefined` would make an outage indistinguishable from every event
 * having a genuinely invalid signature.
 */
export type PublicKeyLookupResult =
  | { readonly outcome: 'found'; readonly publicKeyPem: string }
  | { readonly outcome: 'not-found' }
  | { readonly outcome: 'unavailable'; readonly reason: string };

export interface PublicKeyStore {
  getKey: (dfspId: string) => PublicKeyLookupResult;
}
