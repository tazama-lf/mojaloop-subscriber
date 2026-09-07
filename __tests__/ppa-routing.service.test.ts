// SPDX-License-Identifier: Apache-2.0
import { resolvePpaEndpoint } from '../src/services/ppa-routing.service';
import type { EventType } from '../src/interfaces/event-envelope.interface';

describe('resolvePpaEndpoint - US-MLA-06 routing table (D4; core-knowledge.md §3.4)', () => {
  it.each([
    ['QUOTE', '/QUOTES'],
    ['FXQUOTE', '/FXQUOTES'],
    ['TRANSFER', '/TRANSFERS'],
    ['FXTRANSFER', '/FXTRANSFERS'],
  ] as const)('routes %s to %s - both legs share this endpoint, distinguished by msgType, not URL', (eventType: EventType, endpoint) => {
    expect(resolvePpaEndpoint(eventType)).toBe(endpoint);
  });
});
