// SPDX-License-Identifier: Apache-2.0
import type { EventType } from '../interfaces/event-envelope.interface';

/** `Record<EventType, string>`, not a `switch`: keying on the closed union makes the table exhaustive by construction. */
const PPA_ENDPOINT_BY_EVENT_TYPE: Record<EventType, string> = {
  QUOTE: '/QUOTES',
  FXQUOTE: '/FXQUOTES',
  TRANSFER: '/TRANSFERS',
  FXTRANSFER: '/FXTRANSFERS',
};

/** `msgType` plays no part in endpoint selection - it travels in the envelope body for PPA to read once it arrives. */
export const resolvePpaEndpoint = (eventType: EventType): string => PPA_ENDPOINT_BY_EVENT_TYPE[eventType];
