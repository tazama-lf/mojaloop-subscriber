// SPDX-License-Identifier: Apache-2.0
import { createHmac } from 'node:crypto';
import type { EventType } from '../interfaces/event-envelope.interface';
import type { PiiSecretStore } from '../interfaces/pii.interface';

/**
 * PII tokenization (US-PII-01, US-PII-02; core-knowledge.md §4). Runs as
 * core-knowledge.md §3.2's pipeline step 6 - strictly after step 5 (JWS
 * validation) and strictly before step 7 (envelope construction), wired in
 * `envelope-pipeline.service.ts`, never here: this module knows how to
 * tokenize a body, not where in the pipeline that happens.
 *
 * **Field classification is an explicit allowlist of paths, keyed by
 * `eventType` (core-knowledge.md §4.1's Fields-to-Tokenize table), never a
 * blocklist.** This is what makes "transaction amounts are never tokenized,
 * in any message" (US-PII-01 AC) true *structurally*, not by discipline: a
 * path not named in `TOKENIZE_PATHS_BY_EVENT_TYPE` is never visited, so
 * there is no branch that could coincidentally touch `amount`,
 * `sourceAmount`, `targetAmount`, or any fee field. Same reasoning covers
 * the ILP exemption for TRANSFER/FXTRANSFER (below) and `ilpPacket` itself
 * on the QUOTE callback leg (`putQuotesByID` carries one, confirmed against
 * `classification-cases.json`) - an allowlist walker cannot touch a field it
 * was never told about, so nothing here needs to know an ILP packet exists.
 *
 * **TRANSFER and FXTRANSFER carry no entry at all - confirmed against real
 * captures, not assumed** (the `continue - before phase 4.md` §4 checklist
 * item this satisfies). Every `prepareTransfer`/`prepareFxTransfer` `start`
 * record in `classification-cases.json` was checked directly: `amount`
 * (TRANSFER) or `sourceAmount`/`targetAmount` (FXTRANSFER), `condition`,
 * `payerFsp`/`payeeFsp` or `counterPartyFsp`/`initiatingFsp`, and
 * `ilpPacket` - never a `partyIdInfo` or `personalInfo` field. Every PII
 * field for these two event types lives inside the *decoded* ILP packet
 * (core-knowledge.md §4.1), which this pipeline never decodes (D6,
 * `payload-selection.service.ts`'s own module comment) - there is nothing in
 * the FSPIOP-form body this pipeline ever sees for these two types to
 * tokenize.
 *
 * **FXQUOTE's `partyIdInfo` fields are listed "where present" in the
 * stories, and in practice they are never present** - checked directly
 * against every one of 96 FXQUOTE records (`postFxQuotes`/`putFxQuotesByID`,
 * both legs) across `raw_export_500.json`'s 500 records, zero matches. The
 * paths stay defined below regardless, exactly as US-PII-01 asks: the
 * walker below already treats an absent path as nothing to do (never a
 * failure), so this costs nothing and the code is correct if a future
 * capture ever proves the finding above wrong.
 *
 * **Payee legal name is deliberately not tokenized.** The real `postQuotes`
 * body carries `payee.personalInfo.complexName` alongside the payer's - but
 * core-knowledge.md §4.1's table lists only "Payer legal name", never
 * "Payee legal name". Built to the table exactly, not to the more visually
 * symmetric choice.
 */

const HMAC_ALGORITHM = 'sha256';

/** Recognizable at a glance in logs, storage and tooling (US-PII-02 AC) - and shaped nothing like a real MSISDN or name, so it cannot be confused with unmasked input during review. */
export const TOKEN_PREFIX = 'tkn_';

type FieldPath = readonly string[];

const PATH_HEAD_INDEX = 0;
const PATH_REST_START = 1;
const PATH_EXHAUSTED_LENGTH = 0;

/**
 * A field's value may be a string (`partyIdentifier`) or a structured object
 * (`complexName`, `{firstName, middleName, lastName}`) - both get hashed as
 * one unit rather than field-by-field, since core-knowledge.md §4.1 names
 * `personalInfo.complexName` itself as the field to tokenize, not its
 * sub-fields individually. **Carries the same key-order caveat
 * `jws-verification.service.ts` already documents for its own
 * `JSON.stringify(body)` use**: this is self-consistent for a value produced
 * by parsing the same JSON shape twice, but is not proven stable if a real
 * DFSP ever varies a name object's key order between requests for the same
 * person - accepted here for the identical reason it is accepted there,
 * rather than building a bespoke per-field canonicalizer for one object
 * shape.
 */
const canonicalize = (value: unknown): string => (typeof value === 'string' ? value : JSON.stringify(value));

/**
 * Keyed hashing (US-PII-02 AC) - HMAC, never a bare unkeyed digest: the
 * MSISDN space is small enough to enumerate and match against an unkeyed
 * hash, which is the exact attack a keyed construction exists to prevent.
 * Deterministic by construction (same `value` + same `secret` ⇒ same
 * digest), satisfying US-PII-01's correlation requirement without ever
 * reversing a token. No key-version tag - `plan.md` §7.1 #2's rotation
 * recommendation is for when CCH decides rotation, not for this phase to
 * pre-build (engineering-rules.md §4's "anything 'in case we need it
 * later'").
 */
export const tokenizeValue = (value: unknown, secret: Buffer): string =>
  `${TOKEN_PREFIX}${createHmac(HMAC_ALGORITHM, secret).update(canonicalize(value), 'utf8').digest('hex')}`;

/** core-knowledge.md §4.1's Fields-to-Tokenize table, as data (engineering-rules.md §3's Open/Closed: a table, not a `switch`, so a fifth event type or a corrected path is a row, not a branch). */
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
  // here, not an empty array, is what lets `tokenizeBody` skip the secret
  // lookup entirely for these two types.
};

const getAtPath = (obj: Record<string, unknown>, path: FieldPath): unknown => {
  let current: unknown = obj;
  for (const key of path) {
    if (typeof current !== 'object' || current === null) return undefined;
    current = (current as Record<string, unknown>)[key];
  }
  return current;
};

/**
 * Copies only the objects along `path`, never the sibling branches - the
 * same "clone the spine, share the rest" shape as
 * `envelope-builder.service.ts`'s spread-based construction, kept immutable
 * so the caller's own `body` reference is never mutated
 * (engineering-rules.md §7's "no in-process mutable state" applies to a
 * single record's own object graph, not only cross-record state).
 *
 * **Trusts its one caller's own invariant rather than re-deriving it**
 * (engineering-rules.md §5, "parse at the boundary, trust inward"):
 * `tokenizeBody` only ever calls this after `getAtPath` has already
 * confirmed a value exists at the full path, which is only possible if
 * every intermediate object along that path is already a real object - so
 * `obj[head]` below is never anything else. Re-checking that here would be
 * exactly the unreachable defensive branch engineering-rules.md §5 warns
 * against (dead code kept "just in case").
 */
const setAtPath = (obj: Record<string, unknown>, path: FieldPath, value: unknown): Record<string, unknown> => {
  // `.at()`, not `[0]`/destructuring: its return type is `string | undefined`
  // regardless of `noUncheckedIndexedAccess`, so this guard type-checks
  // identically under both this repo's tsconfigs (the root one lints
  // against, and `tools/tsconfig.json`, which turns the flag on) rather than
  // being "necessary" under one and flagged as dead by the other's linter.
  // Unreachable at runtime regardless - every path in the table above is
  // non-empty.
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
 * US-PII-01 Method step 5: "walk the field list for that event type and hand
 * each matching field's value off to be replaced with its token." Called
 * once per event, strictly after `verifyJws` has already succeeded
 * (enforced in `envelope-pipeline.service.ts`, not here - N3).
 *
 * **An event type with nothing to tokenize never touches the secret store at
 * all** (TRANSFER/FXTRANSFER, no table row above) - `paths` is `undefined`
 * and this returns immediately, the *same* `body` reference untouched. This
 * is deliberate, not an oversight of the fail-closed default
 * (`plan.md` §7.1 #1): a broken secret can never make a TRANSFER/FXTRANSFER
 * record fail to forward, because there was never anything in its body this
 * story protects. Service-level readiness (`health.service.ts`) is what
 * still surfaces a broken secret regardless of which event types happen to
 * be flowing.
 *
 * **A present-but-empty match list still consults the secret store first**
 * (QUOTE/FXQUOTE, even when every listed path turns out absent on this
 * particular record) - a secret outage must be visible for every record of
 * an event type *capable* of carrying PII, not only the ones that happen to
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
    if (value === undefined) continue; // "where present" (FXQUOTE) - absence is not a failure (US-PII-01 AC).
    result = setAtPath(result, path, tokenizeValue(value, lookup.secret));
  }
  return { outcome: 'tokenized', body: result };
};
