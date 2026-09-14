// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { EventType } from '../interfaces/event-envelope.interface';

/**
 * Event classification. Runs on a record that has already passed
 * canonical-record selection (`canonical-record.service.ts`) - this module
 * answers "what type of event is this", never "should this record be looked
 * at at all".
 *
 * **Signal: `operation` alone, not method+resource.** `operation` naming is
 * not symmetric between a step's `start`/`egress` halves, but every
 * canonical record (post-selection) carries a single reliable `operation`
 * value. There is deliberately no method+resource fallback here.
 */

/** operation -> eventType. */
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

// Note: FXTRANSFER's own commit leg fires as `notifyFxTransfer`, never
// `commitTransfer` - the two operations are distinct tags, not the same tag
// meaning two things. Moot either way, since `notifyFxTransfer` is never
// canonical (`canonical-record.service.ts`), so it never reaches this
// function; `commitTransfer` above is TRANSFER-only.

/** Party discovery - out of scope by design, not an error. */
const PARTY_LOOKUP_OPERATIONS: ReadonlySet<string> = new Set([
  'getPartiesByTypeAndID',
  'putPartiesByTypeAndID',
  'putPartiesErrorByTypeAndID',
]);

/** Three, and only three, outcomes - never a bare `EventType | undefined`. Collapsing "recognised but out of scope" and "genuinely unrecognised" into the same `undefined` would make party lookup indistinguishable from a real classification gap. */
export type ClassificationResult =
  | { readonly outcome: 'classified'; readonly eventType: EventType }
  | { readonly outcome: 'party-lookup' }
  | { readonly outcome: 'unclassifiable' };

/** Read `operation`, map it, and say which of the three outcomes applies. */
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

  // No row matched - including the FX-quote-rejection shape, which carries no `operation` tag at all and gets its own distinct counter upstream.
  return { outcome: 'unclassifiable' };
};
