// SPDX-License-Identifier: Apache-2.0
import { classifyEventType } from '../src/services/event-classification.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { EventType } from '../src/interfaces/event-envelope.interface';
import classificationCases from './fixtures/curated/classification-cases.json';
import transferRejections from './fixtures/curated/transfer-rejections.json';

/** Same real-capture fixtures as canonical-record.service.test.ts (engineering-rules.md §10.3). */
interface CaptureRecord {
  value: { payload: AuditRecordBody };
}

const findRecord = (records: CaptureRecord[], operation: string | undefined, action: 'start' | 'egress'): AuditRecordBody => {
  const record = records.find(
    (r) => r.value.payload.metadata.trace.tags.operation === operation && r.value.payload.metadata.event.action === action,
  );
  if (record === undefined) {
    throw new Error(`fixture is missing operation="${String(operation)}" action="${action}" - update the test, not the code`);
  }
  return record.value.payload;
};

const cases = classificationCases as unknown as CaptureRecord[];
const rejections = transferRejections as unknown as CaptureRecord[];

describe('classifyEventType - every EVENT_TYPE_BY_OPERATION row (D2; engineering-rules.md §10.2)', () => {
  it.each([
    ['postQuotes', 'start', 'QUOTE'],
    ['putQuotesByID', 'start', 'QUOTE'],
    ['postFxQuotes', 'start', 'FXQUOTE'],
    ['putFxQuotesByID', 'start', 'FXQUOTE'],
    ['prepareTransfer', 'start', 'TRANSFER'],
    ['commitTransfer', 'egress', 'TRANSFER'],
    ['prepareFxTransfer', 'start', 'FXTRANSFER'],
    ['reserveFxTransfer', 'egress', 'FXTRANSFER'],
  ] as const)('%s/%s classifies as %s', (operation, action, eventType: EventType) => {
    expect(classifyEventType(findRecord(cases, operation, action))).toEqual({ outcome: 'classified', eventType });
  });

  it('a rejected prepareTransfer still classifies as TRANSFER - rejection changes msgType/error (Phase 3), not eventType', () => {
    for (const record of rejections) {
      expect(classifyEventType(record.value.payload)).toEqual({ outcome: 'classified', eventType: 'TRANSFER' });
    }
  });
});

describe('classifyEventType - party lookup is recognised and skipped explicitly, never an accidental fallthrough', () => {
  it.each([
    ['getPartiesByTypeAndID', 'start'],
    ['getPartiesByTypeAndID', 'egress'],
    ['putPartiesByTypeAndID', 'start'],
    ['putPartiesErrorByTypeAndID', 'start'],
    ['putPartiesErrorByTypeAndID', 'egress'],
  ] as const)('%s/%s -> party-lookup, not unclassifiable', (operation, action) => {
    expect(classifyEventType(findRecord(cases, operation, action))).toEqual({ outcome: 'party-lookup' });
  });
});

describe('classifyEventType - operations the classification table deliberately has no row for', () => {
  it.each([
    ['fulfilTransfer', 'start'],
    ['fulfilFxTransfer', 'start'],
    ['notifyFxTransfer', 'egress'],
  ] as const)(
    '%s/%s -> unclassifiable if it ever reached this function directly - the classification table\'s "commitTransfer" ambiguity resolves to no accidental match, not a wrong one',
    (operation, action) => {
      expect(classifyEventType(findRecord(cases, operation, action))).toEqual({ outcome: 'unclassifiable' });
    },
  );

  it('a record with no `operation` tag at all (the confirmed FX-quote-rejection shape) is unclassifiable, not party-lookup', () => {
    expect(classifyEventType(findRecord(cases, undefined, 'egress'))).toEqual({ outcome: 'unclassifiable' });
  });

  it("an operation matching no known row is unclassifiable (no such record has been captured; D2's own assumption is zero exceptions)", () => {
    const hypothetical: AuditRecordBody = {
      id: 'test',
      type: 'audit',
      content: { headers: {} },
      metadata: { event: { action: 'start' }, trace: { traceId: 'test', tags: { operation: 'someFutureOperation' } } },
    };
    expect(classifyEventType(hypothetical)).toEqual({ outcome: 'unclassifiable' });
  });
});
