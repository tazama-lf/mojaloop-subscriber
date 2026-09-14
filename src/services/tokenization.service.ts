// SPDX-License-Identifier: Apache-2.0
import { createHmac } from 'node:crypto';
import type { EventType } from '../interfaces/event-envelope.interface';
import type { PiiSecretStore } from '../interfaces/pii.interface';

/**
 * PII tokenization. Runs strictly after JWS validation and strictly before
 * envelope construction, wired in `envelope-pipeline.service.ts`, never
 * here - this module knows how to tokenize a body, not where in the
 * pipeline that happens.
 *
 * **Field classification is an explicit allowlist of paths, keyed by
 * `eventType`, never a blocklist.** A path not named in
 * `TOKENIZE_PATHS_BY_EVENT_TYPE` is never visited - this is what makes
 * "amounts are never tokenized" true structurally, not by discipline.
 *
 * **TRANSFER and FXTRANSFER carry no entry at all**, confirmed against real
 * captures: every PII field for these two event types lives inside the
 * *decoded* ILP packet, which this pipeline never decodes - there is
 * nothing in the FSPIOP-form body it ever sees for these two types to
 * tokenize.
 *
 * **FXQUOTE's `partyIdInfo` paths stay defined even though they're never
 * observed present in practice** - the walker below treats an absent path
 * as nothing to do, never a failure, so this costs nothing.
 *
 * **Payee legal name is deliberately not tokenized** - only "Payer legal
 * name" is a listed field. Built to the field table exactly, not to the
 * more visually symmetric choice.
 */

const HMAC_ALGORITHM = 'sha256';

/** Recognizable at a glance in logs, storage and tooling - shaped nothing like a real MSISDN or name, so it can't be confused with unmasked input during review. */
export const TOKEN_PREFIX = 'tkn_';

type FieldPath = readonly string[];

const PATH_HEAD_INDEX = 0;
const PATH_REST_START = 1;
const PATH_EXHAUSTED_LENGTH = 0;

/** A field's value may be a string or a structured object (e.g. `complexName`) - both get hashed as one unit rather than field-by-field. */
const canonicalize = (value: unknown): string => (typeof value === 'string' ? value : JSON.stringify(value));

/**
 * Keyed hashing - HMAC, never a bare unkeyed digest: the MSISDN space is
 * small enough to enumerate and match against an unkeyed hash. Deterministic
 * by construction (same value + same secret => same digest), satisfying the
 * correlation requirement without ever reversing a token. No key-version
 * tag - rotation strategy is a decision for later, not to pre-build now.
 */
export const tokenizeValue = (value: unknown, secret: Buffer): string =>
  `${TOKEN_PREFIX}${createHmac(HMAC_ALGORITHM, secret).update(canonicalize(value), 'utf8').digest('hex')}`;

/** The fields-to-tokenize table, as data - a table, not a `switch`, so a corrected path is a row, not a branch. */
const TOKENIZE_PATHS_BY_EVENT_TYPE: Readonly<Partial<Record<EventType, readonly FieldPath[]>>> = {
  QUOTE: [
    ['payer', 'partyIdInfo', 'partyIdentifier'],
    ['payee', 'partyIdInfo', 'partyIdentifier'],
    ['payer', 'personalInfo', 'complexName'],
  ],
  FXQUOTE: [
    ['payer', 'partyIdInfo', 'partyIdentifier'],
    ['payee', 'partyIdInfo', 'partyIdentifier'],
  ],
  // TRANSFER, FXTRANSFER: no entry - see the module comment above. Absence
  // here, not an empty array, lets `tokenizeBody` skip the secret lookup
  // entirely for these two types.
};

const getAtPath = (obj: Record<string, unknown>, path: FieldPath): unknown => {
  let current: unknown = obj;
  for (const key of path) {
    if (typeof current !== 'object' || current === null) return undefined;
    current = (current as Record<string, unknown>)[key];
  }
  return current;
};

/** Copies only the objects along `path`, never the sibling branches, so the caller's own `body` reference is never mutated. Trusts that `getAtPath` already confirmed a value exists at the full path before this is called. */
const setAtPath = (obj: Record<string, unknown>, path: FieldPath, value: unknown): Record<string, unknown> => {
  const head = path.at(PATH_HEAD_INDEX);
  if (head === undefined) return obj;
  const rest = path.slice(PATH_REST_START);
  if (rest.length === PATH_EXHAUSTED_LENGTH) {
    return { ...obj, [head]: value };
  }
  return { ...obj, [head]: setAtPath(obj[head] as Record<string, unknown>, rest, value) };
};

export type TokenizeBodyResult =
  | { readonly outcome: 'tokenized'; readonly body: Record<string, unknown> }
  | { readonly outcome: 'secret-unavailable'; readonly reason: string };

/**
 * Walks the field list for this event type and replaces each matching
 * field's value with its token. Called once per event, strictly after
 * `verifyJws` has already succeeded (enforced in `envelope-pipeline.service.ts`).
 *
 * **An event type with nothing to tokenize never touches the secret store at
 * all** (TRANSFER/FXTRANSFER) - a broken secret can never make one of these
 * records fail to forward, since there was never anything in its body to
 * protect. Service-level readiness still surfaces a broken secret
 * regardless.
 *
 * **A present-but-empty match list still consults the secret store first**
 * (QUOTE/FXQUOTE) - a secret outage must be visible for every record of an
 * event type capable of carrying PII, not only the ones that happen to
 * carry it this time.
 */
export const tokenizeBody = (body: Record<string, unknown>, eventType: EventType, secretStore: PiiSecretStore): TokenizeBodyResult => {
  const paths = TOKENIZE_PATHS_BY_EVENT_TYPE[eventType];
  if (paths === undefined) {
    return { outcome: 'tokenized', body };
  }

  const lookup = secretStore.getSecret();
  if (lookup.outcome === 'unavailable') {
    return { outcome: 'secret-unavailable', reason: lookup.reason };
  }

  let result = body;
  for (const path of paths) {
    const value = getAtPath(result, path);
    if (value === undefined) continue; // "where present" - absence is not a failure.
    result = setAtPath(result, path, tokenizeValue(value, lookup.secret));
  }
  return { outcome: 'tokenized', body: result };
};
