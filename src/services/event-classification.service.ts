// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { EventType } from '../interfaces/event-envelope.interface';

/**
 * Event classification (D2; US-MLA-02; core-knowledge.md §2.4).
 *
 * Runs on a record that has already passed canonical-record selection
 * (`canonical-record.service.ts`, D1) - this module answers "what type of
 * event is this", never "should this record be looked at at all".
 *
 * **Signal: `operation` alone, not method+resource.** D2 settles this
 * against the story text's own proposal (method + resource, `operation` as
 * secondary/confirmatory) - the reverse of what is implemented here. The
 * story's own reasoning is what D2 overturns: `operation` naming is not
 * symmetric between a step's `start` and `egress` halves, but every
 * canonical record (post-D1 selection) carries a single reliable
 * `operation` value, confirmed with zero exceptions across every capture
 * available (cross-reference.md §3.2, F4; plan.md §14 Q2). There is
 * deliberately no method+resource fallback path here - one was tried in the
 * POC's reasoning and rejected, not merely omitted.
 */

/** operation -> eventType, confirmed with zero exceptions (core-knowledge.md §2.4's Classification Table). */
const EVENT_TYPE_BY_OPERATION: Readonly<Partial<Record<string, EventType>>> = {
  postQuotes: 'QUOTE',
  putQuotesByID: 'QUOTE',
  postFxQuotes: 'FXQUOTE',
  putFxQuotesByID: 'FXQUOTE',
  prepareTransfer: 'TRANSFER',
  commitTransfer: 'TRANSFER',
  prepareFxTransfer: 'FXTRANSFER',
  reserveFxTransfer: 'FXTRANSFER',
};

/**
 * The classification table's own text lists `commitTransfer` under **two**
 * rows - once for TRANSFER's fulfil/final-state leg, once for FXTRANSFER's
 * commit leg (`notifyFxTransfer` / `commitTransfer`). That reads as a real
 * ambiguity but is not one in the data: the FXTRANSFER-side commit leg's own
 * `operation` tag is `notifyFxTransfer`, never `commitTransfer` - the
 * table's "/" groups two *different* operation tags under one row label,
 * it does not mean either tag can carry either meaning
 * (cross-reference.md §3.2's "resolves trivially on operation"). Moot in
 * code either way: `notifyFxTransfer` is never canonical (D1;
 * `canonical-record.service.ts`), so it never reaches this function.
 * `commitTransfer` above is TRANSFER-only, matching the POC's live-verified
 * table exactly.
 */

/** Party discovery - out of scope by design (US-MLA-02 AC; FSD §11 Phase 1 Exclusions), not an error. */
const PARTY_LOOKUP_OPERATIONS: ReadonlySet<string> = new Set([
  'getPartiesByTypeAndID',
  'putPartiesByTypeAndID',
  'putPartiesErrorByTypeAndID',
]);

/**
 * Three, and only three, outcomes - never a bare `EventType | undefined`.
 * Collapsing "recognised but out of scope" and "genuinely unrecognised"
 * into the same `undefined` would make party lookup indistinguishable from
 * a real classification gap in the caller, which is exactly the "own
 * comment, never an accidental fallthrough" plan.md §5 requires and the
 * distinct skip-reason counters `engineering-rules.md` §9 requires
 * downstream.
 */
export type ClassificationResult =
  | { readonly outcome: 'classified'; readonly eventType: EventType }
  | { readonly outcome: 'party-lookup' }
  | { readonly outcome: 'unclassifiable' };

/** US-MLA-02 Method steps 1-4: read `operation`, map it, and say which of the three outcomes applies. */
export const classifyEventType = (record: AuditRecordBody): ClassificationResult => {
  const { operation } = record.metadata.trace.tags;

  // Explicit, named skip - never a silent fallthrough into "unclassifiable".
  if (operation !== undefined && PARTY_LOOKUP_OPERATIONS.has(operation)) {
    return { outcome: 'party-lookup' };
  }

  const eventType = operation === undefined ? undefined : EVENT_TYPE_BY_OPERATION[operation];
  if (eventType !== undefined) {
    return { outcome: 'classified', eventType };
  }

  // No row matched - including the confirmed FX-quote-rejection shape,
  // which carries no `operation` tag at all (core-knowledge.md §2.4's "no
  // matching row" case; plan.md §5's own "FX-quote rejection detection"
  // item gives this specific shape its own distinct counter, not this one).
  return { outcome: 'unclassifiable' };
};
