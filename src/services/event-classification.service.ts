// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody } from '../interfaces/audit-record.interface';
import type { EventType } from '../interfaces/event-envelope.interface';

/** Runs on a record that already passed canonical selection - answers "what type of event", never "should this be looked at". */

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

// FXTRANSFER's commit leg fires as `notifyFxTransfer`, never `commitTransfer` above - that stays TRANSFER-only.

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
