// SPDX-License-Identifier: Apache-2.0
import type { EventType } from '../interfaces/event-envelope.interface';

/**
 * US-MLA-06's routing table (D4; core-knowledge.md §3.4) - one endpoint per
 * event type, both legs (request/callback, and TRANSFER/FXTRANSFER's
 * fulfil/reject/abort/error variants) share it, distinguished inside the
 * envelope by `msgType`, never by URL or method. The FSD's fifth endpoint,
 * `/TRANSFERS/NOTIFICATIONS`, does not apply - there is no such event on the
 * wire to route (US-MLA-01/02; `cch-notification-dedup-user-stories.md`).
 *
 * A `Record<EventType, string>`, not a `switch` - the same "table as data"
 * shape `EVENT_TYPE_BY_OPERATION` and `TOKENIZE_PATHS_BY_EVENT_TYPE` already
 * use. Keying on the closed `EventType` union makes the table exhaustive by
 * construction: adding a fifth event type without adding its row here is a
 * compile error, not a silent gap.
 */
const PPA_ENDPOINT_BY_EVENT_TYPE: Record<EventType, string> = {
  QUOTE: '/QUOTES',
  FXQUOTE: '/FXQUOTES',
  TRANSFER: '/TRANSFERS',
  FXTRANSFER: '/FXTRANSFERS',
};

/** `msgType` (set by `buildEnvelope`, US-MLA-04) plays no part in endpoint selection - it travels in the envelope body for PPA to read once it arrives. */
export const resolvePpaEndpoint = (eventType: EventType): string => PPA_ENDPOINT_BY_EVENT_TYPE[eventType];
