// SPDX-License-Identifier: Apache-2.0
import { buildEnvelope, deriveMsgType, extractId } from '../src/services/envelope-builder.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { EventType } from '../src/interfaces/event-envelope.interface';
import classificationCases from './fixtures/curated/classification-cases.json';
import transferRejections from './fixtures/curated/transfer-rejections.json';

/**
 * Every payload here comes from a real capture, never hand-written
 * (engineering-rules.md §10.3), except the two records explicitly
 * constructed and labelled as synthetic below to exercise a branch no real
 * capture has ever hit (mirroring `canonical-record.service.test.ts`'s own
 * convention for the same situation).
 */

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

describe('deriveMsgType - request for POST, callback for PUT/PATCH (US-MLA-04 Method step 2)', () => {
  it.each([
    ['postQuotes', 'start', 'request'],
    ['postFxQuotes', 'start', 'request'],
    ['prepareFxTransfer', 'start', 'request'],
    ['prepareTransfer', 'start', 'request'],
    ['putQuotesByID', 'start', 'callback'],
    ['putFxQuotesByID', 'start', 'callback'],
    ['commitTransfer', 'egress', 'callback'],
    ['reserveFxTransfer', 'egress', 'callback'],
  ] as const)('%s/%s -> %s', (operation, action, expected) => {
    expect(deriveMsgType(findRecord(cases, operation, action))).toBe(expected);
  });

  it('returns undefined for an unrecognised httpMethod (GET) - party lookup never reaches envelope construction, but the function must not silently misclassify it if it did', () => {
    expect(deriveMsgType(findRecord(cases, 'getPartiesByTypeAndID', 'start'))).toBeUndefined();
  });

  it('returns undefined when tags.httpMethod is absent entirely', () => {
    const record = findRecord(cases, 'postQuotes', 'start');
    const stripped: AuditRecordBody = {
      ...record,
      metadata: { ...record.metadata, trace: { ...record.metadata.trace, tags: { ...record.metadata.trace.tags, httpMethod: undefined } } },
    };
    expect(deriveMsgType(stripped)).toBeUndefined();
  });
});

describe('extractId - per-eventType tag, per D3 (US-MLA-04 Method step 1; plan.md §3.2)', () => {
  it.each([
    ['postQuotes', 'start', 'QUOTE'],
    ['putQuotesByID', 'start', 'QUOTE'],
    ['postFxQuotes', 'start', 'FXQUOTE'],
    ['prepareTransfer', 'start', 'TRANSFER'],
    ['commitTransfer', 'egress', 'TRANSFER'],
    ['prepareFxTransfer', 'start', 'FXTRANSFER'],
    ['reserveFxTransfer', 'egress', 'FXTRANSFER'],
  ] as const)('%s/%s (%s) reads its id straight off the direct tag', (operation, action, eventType: EventType) => {
    const id = extractId(findRecord(cases, operation, action), eventType);
    expect(id).toBeDefined();
    expect(id).not.toBe('');
  });

  it(
    "putFxQuotesByID/start (FXQUOTE) falls back to the httpPath trailing segment - new evidence beyond plan.md §3.2's own table: " +
      'the canonical start record carries no conversionRequestId tag directly (14/14 confirmed against raw_export_500.json), only its discarded egress twin does',
    () => {
      const record = findRecord(cases, 'putFxQuotesByID', 'start');
      expect(record.metadata.trace.tags.conversionRequestId).toBeUndefined();
      expect(record.metadata.trace.tags.httpPath).toBeDefined();

      const id = extractId(record, 'FXQUOTE');

      expect(id).toBeDefined();
      expect(id).toBe(record.metadata.trace.tags.httpPath?.split('/').pop());
    },
  );

  /**
   * qa-review-findings.md F-02: the httpPath fallback previously took the
   * last path segment for *any* operation missing its primary id tag, which
   * fabricated an id from the resource name itself - "quotes" for a
   * postQuotes record, "fxQuotes" for postFxQuotes, and a plausible-looking
   * (but wrong) id-shaped segment for putQuotesByID. It is now scoped to the
   * one confirmed exception (putFxQuotesByID) and one confirmed shape
   * (`/fxQuotes/{id}`), so every one of these must fail construction instead.
   */
  it('does not fall back to the httpPath resource-name segment for any operation other than putFxQuotesByID (qa-review-findings.md F-02)', () => {
    const stripTag = (record: AuditRecordBody, tag: 'quoteId' | 'conversionRequestId'): AuditRecordBody => ({
      ...record,
      metadata: {
        ...record.metadata,
        trace: { ...record.metadata.trace, tags: { ...record.metadata.trace.tags, [tag]: undefined } },
      },
    });

    // postQuotes' own httpPath is "/quotes" - the pre-fix fallback fabricated id: "quotes".
    const postQuotes = findRecord(cases, 'postQuotes', 'start');
    expect(postQuotes.metadata.trace.tags.httpPath).toBeDefined();
    expect(extractId(stripTag(postQuotes, 'quoteId'), 'QUOTE')).toBeUndefined();

    // putQuotesByID's own httpPath ends in a plausible-looking id segment - still must not be used; this operation is not the confirmed exception.
    const putQuotesByID = findRecord(cases, 'putQuotesByID', 'start');
    expect(putQuotesByID.metadata.trace.tags.httpPath).toBeDefined();
    expect(extractId(stripTag(putQuotesByID, 'quoteId'), 'QUOTE')).toBeUndefined();

    // postFxQuotes' own httpPath is "/fxQuotes" - the pre-fix fallback fabricated id: "fxQuotes".
    const postFxQuotes = findRecord(cases, 'postFxQuotes', 'start');
    expect(postFxQuotes.metadata.trace.tags.httpPath).toBeDefined();
    expect(extractId(stripTag(postFxQuotes, 'conversionRequestId'), 'FXQUOTE')).toBeUndefined();
  });

  it('returns undefined for putFxQuotesByID itself when neither the direct tag nor httpPath is present - synthetic, no real capture has ever hit this', () => {
    const record = findRecord(cases, 'putFxQuotesByID', 'start');
    const stripped: AuditRecordBody = {
      ...record,
      metadata: {
        ...record.metadata,
        trace: { ...record.metadata.trace, tags: { ...record.metadata.trace.tags, conversionRequestId: undefined, httpPath: undefined } },
      },
    };
    expect(extractId(stripped, 'FXQUOTE')).toBeUndefined();
  });

  it('an httpPath with an empty trailing segment (trailing slash) does not fall back to an empty-string id, for the one operation the fallback is scoped to', () => {
    const record = findRecord(cases, 'putFxQuotesByID', 'start');
    const stripped: AuditRecordBody = {
      ...record,
      metadata: {
        ...record.metadata,
        trace: {
          ...record.metadata.trace,
          tags: { ...record.metadata.trace.tags, conversionRequestId: undefined, httpPath: '/fxQuotes/' },
        },
      },
    };
    expect(extractId(stripped, 'FXQUOTE')).toBeUndefined();
  });
});

describe('buildEnvelope - assembly and the completeness check (US-MLA-04 AC)', () => {
  const baseInput = (record: AuditRecordBody, eventType: EventType) => ({
    record,
    eventType,
    body: { some: 'body' },
    correlationId: 'test-correlation-id',
    timestamp: '2026-01-01T00:00:00.000Z',
  });

  it('builds a complete envelope for each of the four event types (US-MLA-04 AC: "valid envelope for each of the four event types")', () => {
    const table: Array<[string, 'start' | 'egress', EventType]> = [
      ['postQuotes', 'start', 'QUOTE'],
      ['postFxQuotes', 'start', 'FXQUOTE'],
      ['prepareTransfer', 'start', 'TRANSFER'],
      ['prepareFxTransfer', 'start', 'FXTRANSFER'],
    ];
    for (const [operation, action, eventType] of table) {
      const record = findRecord(cases, operation, action);
      const result = buildEnvelope(baseInput(record, eventType));

      expect(result.outcome).toBe('built');
      if (result.outcome !== 'built') throw new Error('unreachable');
      expect(result.envelope.eventType).toBe(eventType);
      expect(result.envelope.msgType).toBe('request');
      expect(result.envelope.id).toBeTruthy();
      expect(result.envelope['fspiop-source']).toBeTruthy();
      expect(result.envelope['fspiop-destination']).toBeTruthy();
      expect(result.envelope.correlationId).toBe('test-correlation-id');
      expect(result.envelope.timestamp).toBe('2026-01-01T00:00:00.000Z');
      expect(result.envelope.body).toEqual({ some: 'body' });
      expect(result.envelope.error).toBeUndefined();
    }
  });

  it('both msgType values are reachable (US-MLA-04 AC: "both msgType values")', () => {
    const request = buildEnvelope(baseInput(findRecord(cases, 'postQuotes', 'start'), 'QUOTE'));
    const callback = buildEnvelope(baseInput(findRecord(cases, 'putQuotesByID', 'start'), 'QUOTE'));
    expect(request.outcome === 'built' && request.envelope.msgType).toBe('request');
    expect(callback.outcome === 'built' && callback.envelope.msgType).toBe('callback');
  });

  it('rejects with "missing msgType" when tags.httpMethod is absent or unrecognised (US-MLA-04 AC: "missing required header")', () => {
    const record = findRecord(cases, 'postQuotes', 'start');
    const stripped: AuditRecordBody = {
      ...record,
      metadata: { ...record.metadata, trace: { ...record.metadata.trace, tags: { ...record.metadata.trace.tags, httpMethod: undefined } } },
    };

    const result = buildEnvelope(baseInput(stripped, 'QUOTE'));

    expect(result).toEqual({ outcome: 'incomplete', detail: expect.stringContaining('missing msgType') });
  });

  it('rejects with "missing id" when the id tag and the httpPath fallback are both absent', () => {
    const record = findRecord(cases, 'postQuotes', 'start');
    const stripped: AuditRecordBody = {
      ...record,
      metadata: {
        ...record.metadata,
        trace: { ...record.metadata.trace, tags: { ...record.metadata.trace.tags, quoteId: undefined, httpPath: undefined } },
      },
    };

    const result = buildEnvelope(baseInput(stripped, 'QUOTE'));

    expect(result).toEqual({ outcome: 'incomplete', detail: expect.stringContaining('missing id') });
  });

  it('rejects with "missing fspiop-source" (US-MLA-04 AC: an event missing fspiop-source/destination is rejected)', () => {
    const record = findRecord(cases, 'postQuotes', 'start');
    const stripped: AuditRecordBody = {
      ...record,
      content: { ...record.content, headers: { ...record.content.headers, 'fspiop-source': undefined } },
    };

    const result = buildEnvelope(baseInput(stripped, 'QUOTE'));

    expect(result).toEqual({ outcome: 'incomplete', detail: 'missing fspiop-source' });
  });

  it('rejects with "missing fspiop-destination"', () => {
    const record = findRecord(cases, 'postQuotes', 'start');
    const stripped: AuditRecordBody = {
      ...record,
      content: { ...record.content, headers: { ...record.content.headers, 'fspiop-destination': undefined } },
    };

    const result = buildEnvelope(baseInput(stripped, 'QUOTE'));

    expect(result).toEqual({ outcome: 'incomplete', detail: 'missing fspiop-destination' });
  });

  it("populates D7's error field from TxInfAndSts.StsRsnInf on the real transfer-rejection fixture, and only there", () => {
    const rejected = rejections[0];
    if (rejected === undefined) throw new Error('fixture is empty');

    const result = buildEnvelope(baseInput(rejected.value.payload, 'TRANSFER'));

    expect(result.outcome).toBe('built');
    if (result.outcome !== 'built') throw new Error('unreachable');
    expect(result.envelope.error).toEqual({ code: '4200', message: 'Payer limit error' });
  });

  it('leaves error undefined on an ordinary (non-rejected) transfer', () => {
    const result = buildEnvelope(baseInput(findRecord(cases, 'prepareTransfer', 'start'), 'TRANSFER'));

    expect(result.outcome).toBe('built');
    if (result.outcome !== 'built') throw new Error('unreachable');
    expect(result.envelope.error).toBeUndefined();
  });
});
