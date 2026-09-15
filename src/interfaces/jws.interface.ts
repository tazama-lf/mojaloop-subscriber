// SPDX-License-Identifier: Apache-2.0

/** The `FSPIOP-Signature` header's real wire shape - not a three-part JWS compact string, but this two-field JSON object, both RFC 4648 §5 base64url. */
export interface FspiopSignatureHeader {
  signature: string;
  protectedHeader: string;
}

/** The only three names this codebase supports. Node's `crypto.verify` algorithm identifiers are derived from these, never hardcoded at the call site. */
export type JwsAlgorithm = 'RS256' | 'RS384' | 'RS512';

/** `Date` is deliberately not typed or checked here - replay-window enforcement needs a clock-skew policy and nonce store this codebase does not build. */
export interface ProtectedHeader {
  alg: string;
  'FSPIOP-Source'?: string;
  'FSPIOP-Destination'?: string;
  'FSPIOP-HTTP-Method'?: string;
  'FSPIOP-URI'?: string;
  [key: string]: unknown;
}

/** Three outcomes, not a bare `string | undefined` - collapsing "no registered key" and "store unreachable" would make an outage indistinguishable from an invalid signature. */
export type PublicKeyLookupResult =
  | { readonly outcome: 'found'; readonly publicKeyPem: string }
  | { readonly outcome: 'not-found' }
  | { readonly outcome: 'unavailable'; readonly reason: string };

export interface PublicKeyStore {
  getKey: (dfspId: string) => PublicKeyLookupResult;
}
