// SPDX-License-Identifier: Apache-2.0
import { parseAuditRecord } from '../src/services/audit-record-parser.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import classificationCases from './fixtures/curated/classification-cases.json';

interface CaptureRecord {
  value: { payload: AuditRecordBody };
}

const cases = classificationCases as unknown as CaptureRecord[];

describe('parseAuditRecord - the unreadable-record path (plan.md §5; engineering-rules.md §6.1 "Permanent")', () => {
  it('parses a real captured record byte-for-byte - the exact shape KafkaClient.run hands the pipeline', () => {
    const original = cases[0]?.value.payload;
    if (original === undefined) throw new Error('fixture is empty');

    const result = parseAuditRecord(JSON.stringify(original));

    expect(result).toEqual({ outcome: 'parsed', record: original });
  });

  it('is unreadable when the Kafka message value is null (no body at all)', () => {
    expect(parseAuditRecord(null)).toEqual({ outcome: 'unreadable', reason: 'empty Kafka message value' });
  });

  it("is unreadable on malformed JSON - the same corruption shape capture-feeder's --corrupt flag produces", () => {
    const result = parseAuditRecord('{"corrupted-by":"capture-feeder --corrupt",partitionID:2,offset:76316');

    expect(result.outcome).toBe('unreadable');
    expect(result.outcome === 'unreadable' && result.reason).toMatch(/malformed JSON/);
  });

  it('is unreadable when the value is valid JSON but not an object at all', () => {
    expect(parseAuditRecord('"just a string"')).toEqual({
      outcome: 'unreadable',
      reason: 'not a topic-event-audit record - missing or malformed metadata/content',
    });
  });

  it('is unreadable when content is missing', () => {
    const result = parseAuditRecord(JSON.stringify({ metadata: { event: { action: 'start' }, trace: { tags: {} } } }));
    expect(result).toEqual({ outcome: 'unreadable', reason: 'not a topic-event-audit record - missing or malformed metadata/content' });
  });

  it('is unreadable when metadata is missing', () => {
    const result = parseAuditRecord(JSON.stringify({ content: {} }));
    expect(result).toEqual({ outcome: 'unreadable', reason: 'not a topic-event-audit record - missing or malformed metadata/content' });
  });

  it('is unreadable when metadata.event.action is neither start nor egress', () => {
    const result = parseAuditRecord(JSON.stringify({ content: {}, metadata: { event: { action: 'sideways' }, trace: { tags: {} } } }));
    expect(result).toEqual({ outcome: 'unreadable', reason: 'not a topic-event-audit record - missing or malformed metadata/content' });
  });

  it('is unreadable when metadata.trace.tags is missing - the field every downstream stage reads unguarded', () => {
    const result = parseAuditRecord(JSON.stringify({ content: {}, metadata: { event: { action: 'start' }, trace: {} } }));
    expect(result).toEqual({ outcome: 'unreadable', reason: 'not a topic-event-audit record - missing or malformed metadata/content' });
  });
});
