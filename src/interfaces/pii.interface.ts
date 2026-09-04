// SPDX-License-Identifier: Apache-2.0

/**
 * The PII tokenization secret port (US-PII-02; core-knowledge.md §4.2).
 *
 * Mirrors `PublicKeyStore`'s shape (jws.interface.ts) — a synchronous,
 * in-memory lookup a service never awaits — but carries exactly one value,
 * not a directory keyed by lookup id: US-PII-02's own AC asks for a single
 * secret "loaded once, when the service starts", never a per-caller key.
 *
 * Two outcomes, not a bare `Buffer | undefined`, for the same reason
 * `PublicKeyLookupResult` isn't: a caller must be able to tell "the secret
 * genuinely failed to load" apart from any other falsy state, since that
 * distinction is exactly what gates `/health/ready`
 * (engineering-rules.md §8; core-knowledge.md §4.2).
 */
export type PiiSecretLookupResult =
  { readonly outcome: 'available'; readonly secret: Buffer } | { readonly outcome: 'unavailable'; readonly reason: string };

export interface PiiSecretStore {
  getSecret: () => PiiSecretLookupResult;
}
