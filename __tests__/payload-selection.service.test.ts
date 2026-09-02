// SPDX-License-Identifier: Apache-2.0
import { selectPayload } from '../src/services/payload-selection.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import classificationCases from './fixtures/curated/classification-cases.json';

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

describe('selectPayload - the FSPIOP form, per family (D6; engineering-rules.md §10.2)', () => {
  it("prefers transformedPayload on a quote-family record - content.payload there is Mojaloop's own ISO form, not FSPIOP", () => {
    const payload = selectPayload(findRecord(cases, 'postQuotes', 'start'));
    expect(payload).toEqual(
      expect.objectContaining({
        quoteId: expect.any(String) as string,
        payer: expect.anything() as unknown,
        payee: expect.anything() as unknown,
      }),
    );
    // The ISO-form fields that live on this same record's content.payload must never leak through.
    expect(payload).not.toHaveProperty('CdtTrfTxInf');
  });

  it.each([
    ['postQuotes', 'start'],
    ['putQuotesByID', 'start'],
    ['postFxQuotes', 'start'],
    ['putFxQuotesByID', 'start'],
  ] as const)('%s/%s selects transformedPayload (quote family)', (operation, action) => {
    const record = findRecord(cases, operation, action);
    expect(selectPayload(record)).toBe(record.content.transformedPayload);
  });

  it.each([
    ['prepareTransfer', 'start', 'ilpPacket'],
    ['prepareFxTransfer', 'start', 'commitRequestId'],
  ] as const)(
    '%s/%s selects content.payload directly - already the FSPIOP form, no transformedPayload exists on transfer-family records',
    (operation, action, hallmarkField) => {
      const record = findRecord(cases, operation, action);
      expect(record.content.transformedPayload).toBeUndefined();
      expect(selectPayload(record)).toBe(record.content.payload);
      expect(selectPayload(record)).toHaveProperty(hallmarkField);
    },
  );

  it('returns undefined, not {}, when neither field is present - the party-lookup GET has no body at all', () => {
    const record = findRecord(cases, 'getPartiesByTypeAndID', 'start');
    expect(record.content.payload).toBeUndefined();
    expect(record.content.transformedPayload).toBeUndefined();
    expect(selectPayload(record)).toBeUndefined();
  });
});
