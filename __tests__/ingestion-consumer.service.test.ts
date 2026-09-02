// SPDX-License-Identifier: Apache-2.0
import { createIngestionHandler } from '../src/services/ingestion-consumer.service';
import * as ingestionService from '../src/services/ingestion.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { ConsumedMessage, KafkaConnection } from '../src/interfaces/kafka.interface';
import type { Logger } from '../src/interfaces/logger.interface';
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

const toMessage = (record: AuditRecordBody, partition = 2, offset = '76316'): ConsumedMessage => ({
  partition,
  offset,
  key: 'test-key',
  value: JSON.stringify(record),
  headers: {},
  timestamp: '1786460417130',
});

const buildKafka = (): jest.Mocked<Pick<KafkaConnection, 'advance'>> => ({ advance: jest.fn().mockResolvedValue(undefined) });
const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });

describe('createIngestionHandler - advances the offset unconditionally, logs distinctly per outcome (plan.md §5)', () => {
  it('logs and advances for a forwarded record', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger);

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.log).toHaveBeenCalledWith(expect.stringContaining('Forwarded QUOTE'), 'ingestion');
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
  });

  it('logs at error and advances for an unreadable record', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger);

    await handler({ partition: 2, offset: '76316', key: null, value: null, headers: {}, timestamp: '1' });

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unreadable record'), undefined, 'ingestion');
    expect(kafka.advance).toHaveBeenCalledWith(2, '76316');
  });

  it('logs at warn and advances for an FX-quote rejection - never silently identical to an ordinary skip', async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger);
    const first = fxRejections[0];
    if (first === undefined) throw new Error('fixture is empty');

    await handler(toMessage(first.value.payload));

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('FX-quote rejected'), 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
  });

  it("logs at warn and advances for an unclassifiable outcome - covers this wrapper's own switch, since processRecord itself can never produce this reason today (ingestion.service.test.ts's own note on why)", async () => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger);
    const processRecordSpy = jest
      .spyOn(ingestionService, 'processRecord')
      .mockReturnValueOnce({ outcome: 'skipped', reason: 'unclassifiable' });

    await handler(toMessage(findRecord(cases, 'postQuotes', 'start')));

    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('Unclassifiable'), 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
    processRecordSpy.mockRestore();
  });

  it.each([
    ['postQuotes', 'egress', 'egress'],
    ['putPartiesByTypeAndID', 'start', 'party-lookup'],
  ] as const)('logs at debug and advances for a %s/%s skip (reason: %s) - expected, never an error', async (operation, action, reason) => {
    const kafka = buildKafka();
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger);

    await handler(toMessage(findRecord(cases, operation, action)));

    expect(logger.debug).toHaveBeenCalledWith(expect.stringContaining(`Skipped (${reason})`), 'ingestion');
    expect(kafka.advance).toHaveBeenCalled();
  });

  it("never lets an exception escape - an advance failure is caught and logged, not thrown (the port's own contract)", async () => {
    const kafka: jest.Mocked<Pick<KafkaConnection, 'advance'>> = { advance: jest.fn().mockRejectedValue(new Error('broker unreachable')) };
    const logger = buildLogger();
    const handler = createIngestionHandler(kafka, logger);

    await expect(handler(toMessage(findRecord(cases, 'postQuotes', 'start')))).resolves.toBeUndefined();

    expect(logger.error).toHaveBeenCalledWith(expect.stringContaining('Unhandled failure'), expect.any(Error), 'ingestion');
  });
});
