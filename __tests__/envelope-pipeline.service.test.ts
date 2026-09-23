// SPDX-License-Identifier: Apache-2.0
import { buildEnvelopeFromKafkaValue } from '../src/services/envelope-pipeline.service';
import * as envelopeSchemaValidatorService from '../src/services/envelope-schema-validator.service';
import { selectPayload } from '../src/services/payload-selection.service';
import { TOKEN_PREFIX } from '../src/services/tokenization.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { PiiSecretStore } from '../src/interfaces/pii.interface';
import classificationCases from './fixtures/curated/classification-cases.json';
import fxQuoteRejections from './fixtures/curated/fxquote-rejections.json';

/**
 * The composed decision (`processRecord` -> tokenization -> `buildEnvelope` -> schema check), tested
 * through its one public surface. What this file proves is the composition: a skip from any stage
 * short-circuits correctly, and the reasons/details cross each stage boundary unchanged.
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
const fxRejections = fxQuoteRejections as unknown as CaptureRecord[];

const withHeader = (record: AuditRecordBody, name: string, value: string | undefined): AuditRecordBody => ({
  ...record,
  content: { ...record.content, headers: { ...record.content.headers, [name]: value } },
});

const PII_SECRET = Buffer.from('test-pii-secret');
/**
 * `secret` is deliberately a required parameter, not a defaulted one - a default of `= PII_SECRET` would
 * silently substitute the real secret on an explicit `buildSecretStore(undefined)`.
 */
const buildSecretStore = (secret: Buffer | undefined): PiiSecretStore => ({
  getSecret: () =>
    secret === undefined ? { outcome: 'unavailable', reason: 'test: secret not configured' } : { outcome: 'available', secret },
});

const baseDeps = (secretStore: PiiSecretStore = buildSecretStore(PII_SECRET)) => ({
  secretStore,
  correlationId: 'test-correlation-id',
  timestamp: '2026-01-01T00:00:00.000Z',
});

describe('buildEnvelopeFromKafkaValue - the composed classification + tokenization + envelope decision', () => {
  it('a captured record forwards a schema-valid envelope (the full happy path, no stage mocked)', () => {
    const record = findRecord(cases, 'postQuotes', 'start');

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps());

    expect(result.outcome).toBe('forwarded');
    if (result.outcome !== 'forwarded') throw new Error('unreachable');
    expect(result.envelope.eventType).toBe('QUOTE');
    expect(result.envelope.correlationId).toBe('test-correlation-id');
  });

  it('a forwarded QUOTE carries tokenized party-identity fields, with the amount untouched', () => {
    const record = findRecord(cases, 'postQuotes', 'start');
    const originalBody = selectPayload(record) as Record<string, unknown>;
    const originalPayer = originalBody.payer as Record<string, unknown>;
    const originalPartyIdentifier = (originalPayer.partyIdInfo as Record<string, unknown>).partyIdentifier;

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps());

    expect(result.outcome).toBe('forwarded');
    if (result.outcome !== 'forwarded') throw new Error('unreachable');
    const payer = result.envelope.body.payer as Record<string, unknown>;
    const payee = result.envelope.body.payee as Record<string, unknown>;
    expect((payer.partyIdInfo as Record<string, unknown>).partyIdentifier).toMatch(new RegExp(`^${TOKEN_PREFIX}`));
    expect((payer.partyIdInfo as Record<string, unknown>).partyIdentifier).not.toBe(originalPartyIdentifier);
    expect((payee.partyIdInfo as Record<string, unknown>).partyIdentifier).toMatch(new RegExp(`^${TOKEN_PREFIX}`));
    expect((payer.personalInfo as Record<string, unknown>).complexName).toMatch(new RegExp(`^${TOKEN_PREFIX}`));
    expect(result.envelope.body.amount).toEqual(originalBody.amount);
  });

  // The switch validates DFSP signatures before a record reaches the audit topic; MLA does not re-validate.
  describe('the fspiop-signature header has no bearing on the outcome', () => {
    const forwardedEnvelope = (record: AuditRecordBody) => {
      const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps());
      if (result.outcome !== 'forwarded') throw new Error(`expected forwarded, got ${JSON.stringify(result)}`);
      return result.envelope;
    };

    it('a record with no fspiop-signature header forwards the same envelope as one carrying it', () => {
      const record = findRecord(cases, 'postQuotes', 'start');

      expect(forwardedEnvelope(withHeader(record, 'fspiop-signature', undefined))).toEqual(forwardedEnvelope(record));
    });

    it('a record with a tampered fspiop-signature header forwards the same envelope as one carrying the captured header', () => {
      const record = findRecord(cases, 'postQuotes', 'start');
      const tampered = withHeader(record, 'fspiop-signature', JSON.stringify({ signature: 'AAAA', protectedHeader: 'AAAA' }));

      expect(forwardedEnvelope(tampered)).toEqual(forwardedEnvelope(record));
    });
  });

  it('an unavailable PII secret is skipped, fail-closed - never forwarded with raw PII (plan.md §7.1 #1)', () => {
    const record = findRecord(cases, 'postQuotes', 'start');

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps(buildSecretStore(undefined)));

    expect(result).toEqual({ outcome: 'skipped', reason: 'pii-secret-unavailable', detail: expect.any(String), eventType: 'QUOTE' });
  });

  it('a TRANSFER record forwards with its body completely unaffected by tokenization - nothing in it is on the Fields-to-Tokenize table', () => {
    const record = findRecord(cases, 'prepareTransfer', 'start');
    const originalBody = selectPayload(record) as Record<string, unknown>;

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps());

    expect(result.outcome).toBe('forwarded');
    if (result.outcome !== 'forwarded') throw new Error('unreachable');
    expect(result.envelope.body).toEqual(originalBody);
  });

  it('a Phase 2 skip (unreadable) short-circuits before tokenization or envelope construction ever run - the reason/detail pass through unchanged', () => {
    const result = buildEnvelopeFromKafkaValue(null, baseDeps());

    expect(result).toEqual({ outcome: 'skipped', reason: 'unreadable', detail: expect.any(String) });
  });

  it('a Phase 2 skip (fx-quote-rejected) also short-circuits before tokenization runs', () => {
    const first = fxRejections[0];
    if (first === undefined) throw new Error('fixture is empty');

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(first.value.payload), baseDeps());

    expect(result).toEqual({ outcome: 'skipped', reason: 'fx-quote-rejected' });
  });

  it('a record missing fspiop-destination is surfaced as incomplete-envelope, not silently forwarded', () => {
    const noDestination = withHeader(findRecord(cases, 'postQuotes', 'start'), 'fspiop-destination', undefined);

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(noDestination), baseDeps());

    expect(result).toEqual({
      outcome: 'skipped',
      reason: 'incomplete-envelope',
      detail: expect.stringContaining('fspiop-destination'),
      eventType: 'QUOTE',
    });
  });

  it("a schema-invalid envelope is caught by the defensive backstop check and never forwarded - forced via a spy, since buildEnvelope's own completeness check makes this otherwise unreachable", () => {
    const record = findRecord(cases, 'postQuotes', 'start');
    const validateSpy = jest
      .spyOn(envelopeSchemaValidatorService, 'validateEnvelopeSchema')
      .mockReturnValueOnce({ valid: false, errors: [] });

    const result = buildEnvelopeFromKafkaValue(JSON.stringify(record), baseDeps());

    expect(result).toEqual({ outcome: 'skipped', reason: 'invalid-envelope-schema', detail: expect.any(String), eventType: 'QUOTE' });
    validateSpy.mockRestore();
  });
});
