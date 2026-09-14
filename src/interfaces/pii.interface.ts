// SPDX-License-Identifier: Apache-2.0

/**
 * The PII tokenization secret port. Mirrors `PublicKeyStore`'s shape - a
 * synchronous, in-memory lookup a service never awaits - but carries
 * exactly one value, loaded once when the service starts.
 *
 * Two outcomes, not a bare `Buffer | undefined` - a caller must be able to
 * tell "the secret genuinely failed to load" apart from any other falsy
 * state, since that gates `/health/ready`.
 */
export type PiiSecretLookupResult =
  { readonly outcome: 'available'; readonly secret: Buffer } | { readonly outcome: 'unavailable'; readonly reason: string };

export interface PiiSecretStore {
  getSecret: () => PiiSecretLookupResult;
}
