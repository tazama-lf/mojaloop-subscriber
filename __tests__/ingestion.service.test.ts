// SPDX-License-Identifier: Apache-2.0
import { processRecord } from '../src/services/ingestion.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import classificationCases from './fixtures/curated/classification-cases.json';
import fxQuoteRejections from './fixtures/curated/fxquote-rejections.json';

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
const fxRejections = fxQuoteRejections as unknown as CaptureRecord[];

describe("processRecord - Phase 2's full per-record decision, in order (plan.md §5's exit criterion)", () => {
  it('is unreadable when the Kafka message value is null', () => {
    expect(processRecord(null)).toEqual({ outcome: 'skipped', reason: 'unreadable', detail: 'empty Kafka message value' });
  });

  it('is unreadable on malformed JSON, with the parse failure reason carried through as `detail`', () => {
    const result = processRecord('{not valid json');
    expect(result.outcome).toBe('skipped');
    expect(result.outcome === 'skipped' && result.reason).toBe('unreadable');
    expect(result.outcome === 'skipped' && result.detail).toMatch(/malformed JSON/);
  });

  it('is fx-quote-rejected before it ever reaches canonical selection - checked first, per the ordering constraint', () => {
    const first = fxRejections[0];
    if (first === undefined) throw new Error('fixture is empty');

    expect(processRecord(JSON.stringify(first.value.payload))).toEqual({ outcome: 'skipped', reason: 'fx-quote-rejected' });
  });

  it('is skipped as egress for the non-canonical half of a double-written step', () => {
    const record = findRecord(cases, 'postQuotes', 'egress');
    expect(processRecord(JSON.stringify(record))).toEqual({ outcome: 'skipped', reason: 'egress' });
  });

  it('is skipped as egress for an operation D5 superseded (fulfilTransfer - never canonical)', () => {
    const record = findRecord(cases, 'fulfilTransfer', 'start');
    expect(processRecord(JSON.stringify(record))).toEqual({ outcome: 'skipped', reason: 'egress' });
  });

  it('is skipped as party-lookup for a canonical party-discovery record', () => {
    const record = findRecord(cases, 'putPartiesByTypeAndID', 'start');
    expect(processRecord(JSON.stringify(record))).toEqual({ outcome: 'skipped', reason: 'party-lookup' });
  });

  it('an operation unknown to every table is caught by canonical selection first, as egress - it can never reach classification and read as unclassifiable', () => {
    // CANONICAL_ACTION_BY_OPERATION's own operations are a strict subset of
    // EVENT_TYPE_BY_OPERATION's + PARTY_LOOKUP_OPERATIONS' - by
    // construction, nothing that passes canonical selection can fail
    // classification. `classifyEventType`'s own test suite covers the
    // 'unclassifiable' outcome directly (a record that never reaches this
    // far); this test documents why `processRecord` cannot exercise it via
    // that path.
    const hypothetical: AuditRecordBody = {
      id: 'test',
      type: 'audit',
      content: { headers: {}, payload: {} },
      metadata: { event: { action: 'start' }, trace: { traceId: 'test', tags: { operation: 'someFutureOperation' } } },
    };

    expect(processRecord(JSON.stringify(hypothetical))).toEqual({ outcome: 'skipped', reason: 'egress' });
  });

  it('is forwarded for a canonical, classified quote request - eventType and body resolved correctly', () => {
    const record = findRecord(cases, 'postQuotes', 'start');

    const result = processRecord(JSON.stringify(record));

    expect(result).toEqual({ outcome: 'forwarded', record, eventType: 'QUOTE', body: record.content.transformedPayload });
  });

  it('is forwarded for a canonical, classified transfer prepare - the FSPIOP form selected directly from content.payload', () => {
    const record = findRecord(cases, 'prepareTransfer', 'start');

    const result = processRecord(JSON.stringify(record));

    expect(result).toEqual({ outcome: 'forwarded', record, eventType: 'TRANSFER', body: record.content.payload });
  });

  it('is skipped as unreadable when a canonical, classified record has no body at all (no such capture exists; synthetic defensive path)', () => {
    const hypothetical: AuditRecordBody = {
      id: 'test',
      type: 'audit',
      content: { headers: {} },
      metadata: { event: { action: 'start' }, trace: { traceId: 'test', tags: { operation: 'postQuotes' } } },
    };

    expect(processRecord(JSON.stringify(hypothetical))).toEqual({
      outcome: 'skipped',
      reason: 'unreadable',
      detail: 'canonical, classified record has no body',
    });
  });
});
