// SPDX-License-Identifier: Apache-2.0
import { isCanonicalRecord, isTransferRejection } from '../src/services/canonical-record.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import classificationCases from './fixtures/curated/classification-cases.json';
import transferRejections from './fixtures/curated/transfer-rejections.json';
import corridor01 from './fixtures/DRPP_Kafka_E2E_Pack/01_MWK_to_ZMW_PRIMARY/raw_messages.json';

/**
 * Every payload here comes from a real capture, never hand-written
 * (engineering-rules.md §10.3) - `classification-cases.json` is one curated
 * record per (`operation`, `start`/`egress`) pair with a provenance file
 * (`tools/curate-fixtures`), which is exactly the "every table row" fixture
 * `continue - before phase 2.md` §4 points at for this table.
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
const corridor = corridor01 as unknown as CaptureRecord[];

describe('isCanonicalRecord - every CANONICAL_ACTION_BY_OPERATION row (D1; engineering-rules.md §10.2)', () => {
  it.each([
    ['postQuotes', 'start', true],
    ['postQuotes', 'egress', false],
    ['putQuotesByID', 'start', true],
    ['putQuotesByID', 'egress', false],
    ['postFxQuotes', 'start', true],
    ['postFxQuotes', 'egress', false],
    ['putFxQuotesByID', 'start', true],
    ['putFxQuotesByID', 'egress', false],
    ['prepareFxTransfer', 'start', true],
    ['prepareFxTransfer', 'egress', false],
  ] as const)('%s/%s -> canonical=%s (double-written; start wins)', (operation, action, expected) => {
    expect(isCanonicalRecord(findRecord(cases, operation, action))).toBe(expected);
  });

  it.each([
    ['fulfilTransfer', 'start'],
    ['fulfilFxTransfer', 'start'],
  ] as const)('%s/%s is never canonical - superseded by its egress-only replacement, per D5', (operation, action) => {
    expect(isCanonicalRecord(findRecord(cases, operation, action))).toBe(false);
  });

  it.each([
    ['commitTransfer', 'egress'],
    ['reserveFxTransfer', 'egress'],
  ] as const)('%s/%s is canonical - egress-only, F1', (operation, action) => {
    expect(isCanonicalRecord(findRecord(cases, operation, action))).toBe(true);
  });

  it("notifyFxTransfer/egress is never canonical - commitTransfer already carries FXTRANSFER's terminal state", () => {
    expect(isCanonicalRecord(findRecord(cases, 'notifyFxTransfer', 'egress'))).toBe(false);
  });

  it('putPartiesByTypeAndID/start is canonical - the callback carries the party data; classification (US-MLA-02) skips it as out of scope, not canonical selection', () => {
    expect(isCanonicalRecord(findRecord(cases, 'putPartiesByTypeAndID', 'start'))).toBe(true);
  });

  it.each([
    ['putPartiesErrorByTypeAndID', 'start', true],
    ['putPartiesErrorByTypeAndID', 'egress', false],
  ] as const)(
    '%s/%s -> canonical=%s (overwhelmingly a start record; the off-pattern egress half is skipped like any other)',
    (operation, action, expected) => {
      expect(isCanonicalRecord(findRecord(cases, operation, action))).toBe(expected);
    },
  );

  it.each([
    ['getPartiesByTypeAndID', 'start'],
    ['getPartiesByTypeAndID', 'egress'],
  ] as const)('%s/%s is never canonical - the bodyless party-discovery GET has no table row at all', (operation, action) => {
    expect(isCanonicalRecord(findRecord(cases, operation, action))).toBe(false);
  });

  it('an operation with no `operation` tag at all is never canonical (the confirmed FX-quote-rejection shape carries none)', () => {
    expect(isCanonicalRecord(findRecord(cases, undefined, 'egress'))).toBe(false);
  });

  describe('prepareTransfer - the overloaded operation', () => {
    it('start is canonical (the request)', () => {
      expect(isCanonicalRecord(findRecord(cases, 'prepareTransfer', 'start'))).toBe(true);
    });

    it('egress is NOT canonical on the happy path - a harmless duplicate of start, correctly discarded', () => {
      // classification-cases.json's own prepareTransfer/egress record happens to
      // be a rejection (curated from a corridor where that leg was rejected) -
      // the harmless-duplicate shape comes from a corridor that settled COMM.
      expect(isCanonicalRecord(findRecord(corridor, 'prepareTransfer', 'egress'))).toBe(false);
    });

    it('egress IS canonical when it is the rejection shape - the special case that overrides the table', () => {
      for (const record of rejections) {
        expect(isCanonicalRecord(record.value.payload)).toBe(true);
      }
    });
  });
});

describe('isTransferRejection - the payload shape-check (D1; plan.md §5)', () => {
  it('is true for every curated transfer-rejection record - StsRsnInf present, ilpPacket absent', () => {
    for (const record of rejections) {
      expect(isTransferRejection(record.value.payload)).toBe(true);
    }
  });

  it('is false for a normal prepareTransfer request (ilpPacket present, no StsRsnInf)', () => {
    expect(isTransferRejection(findRecord(cases, 'prepareTransfer', 'start'))).toBe(false);
  });

  it("is false for prepareTransfer's harmless egress duplicate on the happy path (neither field present)", () => {
    expect(isTransferRejection(findRecord(corridor, 'prepareTransfer', 'egress'))).toBe(false);
  });

  it('is false when no transfer body is present at all (e.g. a quote record)', () => {
    expect(isTransferRejection(findRecord(cases, 'postQuotes', 'start'))).toBe(false);
  });

  it("is false for a hypothetical record carrying both shapes at once (no such capture exists; this asserts the predicate's own AND, not real wire behaviour)", () => {
    const hypothetical: AuditRecordBody = {
      id: 'test',
      type: 'audit',
      content: {
        headers: {},
        payload: { TxInfAndSts: { StsRsnInf: { Rsn: { Prtry: '9999' }, AddtlInf: 'synthetic' } }, ilpPacket: 'present' },
      },
      metadata: { event: { action: 'egress' }, trace: { traceId: 'test', tags: {} } },
    };
    expect(isTransferRejection(hypothetical)).toBe(false);
  });
});
