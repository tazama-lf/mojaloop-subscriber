// SPDX-License-Identifier: Apache-2.0
import { createHmac } from 'node:crypto';
import type { EventType } from '../interfaces/event-envelope.interface';
import type { PiiSecretStore } from '../interfaces/pii.interface';

/**
 * An explicit allowlist of paths keyed by `eventType`, never a blocklist - a path not named here
 * is never visited. TRANSFER/FXTRANSFER have no entry: their PII lives in the decoded ILP packet.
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

/** HMAC, never a bare unkeyed digest - the MSISDN space is small enough to enumerate and match against an unkeyed hash. */
export const tokenizeValue = (value: unknown, secret: Buffer): string =>
  `${TOKEN_PREFIX}${createHmac(HMAC_ALGORITHM, secret).update(canonicalize(value), 'utf8').digest('hex')}`;

/** The fields-to-tokenize table, as data - a table, not a `switch`, so a corrected path is a row, not a branch. */
const TOKENIZE_PATHS_BY_EVENT_TYPE: Readonly<Partial<Record<EventType, readonly FieldPath[]>>> = {
  QUOTE: [
    ['payer', 'partyIdInfo', 'partyIdentifier'],
    ['payee', 'partyIdInfo', 'partyIdentifier'],
    ['payer', 'personalInfo', 'complexName'],
    ['payee', 'personalInfo', 'complexName'],
    ['payer', 'name'],
    ['payee', 'name'],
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
 * TRANSFER/FXTRANSFER never touch the secret store (nothing to protect); QUOTE/FXQUOTE always
 * consult it first even with an empty match list, so a secret outage is visible for every record
 * of an event type capable of carrying PII.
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
