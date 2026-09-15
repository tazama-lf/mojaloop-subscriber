// SPDX-License-Identifier: Apache-2.0

/** Two outcomes, not a bare `Buffer | undefined` - a caller must tell "genuinely failed to load" apart from any other falsy state, since that gates `/health/ready`. */
export type PiiSecretLookupResult =
  { readonly outcome: 'available'; readonly secret: Buffer } | { readonly outcome: 'unavailable'; readonly reason: string };

export interface PiiSecretStore {
  getSecret: () => PiiSecretLookupResult;
}
