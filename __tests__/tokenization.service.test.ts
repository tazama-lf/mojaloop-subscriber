// SPDX-License-Identifier: Apache-2.0
import { createHmac, randomBytes } from 'node:crypto';
import { selectPayload } from '../src/services/payload-selection.service';
import { tokenizeBody, tokenizeValue, TOKEN_PREFIX } from '../src/services/tokenization.service';
import type { AuditRecordBody } from '../src/interfaces/audit-record.interface';
import type { EventType } from '../src/interfaces/event-envelope.interface';
import type { PiiSecretStore } from '../src/interfaces/pii.interface';
import classificationCases from './fixtures/curated/classification-cases.json';

/**
 * Every body below comes from `classification-cases.json` - a real capture,
 * never hand-written (engineering-rules.md §10.3) - with one narrow
 * exception noted at its own test: the "where present" FXQUOTE branch has no
 * real-capture example at all (see the finding this file's own FXQUOTE
 * describe block documents), so that one test constructs the minimal shape
 * needed to exercise the path-walking mechanism directly.
 */

interface CaptureRecord {
  value: { payload: AuditRecordBody };
}

const cases = classificationCases as unknown as CaptureRecord[];

const findRecord = (operation: string, action: 'start' | 'egress'): AuditRecordBody => {
  const record = cases.find(
    (r) => r.value.payload.metadata.trace.tags.operation === operation && r.value.payload.metadata.event.action === action,
  );
  if (record === undefined) {
    throw new Error(`fixture is missing operation="${operation}" action="${action}" - update the test, not the code`);
  }
  return record.value.payload;
};

const bodyOf = (operation: string, action: 'start' | 'egress'): Record<string, unknown> => {
  const body = selectPayload(findRecord(operation, action));
  if (body === undefined) throw new Error('fixture has no body - update the test, not the code');
  return body;
};

const SECRET = randomBytes(32);
const buildSecretStore = (secret: Buffer | undefined): PiiSecretStore => ({
  getSecret: () =>
    secret === undefined ? { outcome: 'unavailable', reason: 'test: secret not configured' } : { outcome: 'available', secret },
});

const asObject = (value: unknown): Record<string, unknown> => value as Record<string, unknown>;
const TOKEN_PATTERN = new RegExp(`^${TOKEN_PREFIX}[0-9a-f]{64}$`);

describe('tokenizeValue - the keyed-hash construction (US-PII-02)', () => {
  it('carries the recognizable prefix required by the AC', () => {
    expect(tokenizeValue('+260976001234', SECRET)).toMatch(TOKEN_PATTERN);
  });

  it('is deterministic - the same value and secret always produce the same token', () => {
    expect(tokenizeValue('+260976001234', SECRET)).toBe(tokenizeValue('+260976001234', SECRET));
  });

  it('is keyed, not a bare hash - a different secret produces a different token for the identical input', () => {
    const otherSecret = randomBytes(32);
    expect(tokenizeValue('+260976001234', SECRET)).not.toBe(tokenizeValue('+260976001234', otherSecret));
  });

  it('is genuinely HMAC-SHA256, verified against a manually-computed digest, not merely "looks hashed"', () => {
    const expected = `${TOKEN_PREFIX}${createHmac('sha256', SECRET).update('+260976001234', 'utf8').digest('hex')}`;
    expect(tokenizeValue('+260976001234', SECRET)).toBe(expected);
  });

  it('tokenizes a structured value (an object, e.g. complexName) as one unit, not per sub-field', () => {
    const name = { firstName: 'Firstname-Test', lastName: 'Lastname-Test', middleName: 'Middlename-Test' };
    expect(tokenizeValue(name, SECRET)).toMatch(TOKEN_PATTERN);
  });

  it('two different names produce two different tokens', () => {
    const a = { firstName: 'A', lastName: 'A' };
    const b = { firstName: 'B', lastName: 'B' };
    expect(tokenizeValue(a, SECRET)).not.toBe(tokenizeValue(b, SECRET));
  });
});

describe('tokenizeBody - QUOTE (postQuotes request leg)', () => {
  it('tokenizes every field the Fields-to-Tokenize table lists for QUOTE, against a real capture', () => {
    const body = bodyOf('postQuotes', 'start');

    const result = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));
    if (result.outcome !== 'tokenized') throw new Error('unreachable');

    const payer = asObject(result.body.payer);
    const payee = asObject(result.body.payee);
    expect(asObject(payer.partyIdInfo).partyIdentifier).toMatch(TOKEN_PATTERN);
    expect(asObject(payee.partyIdInfo).partyIdentifier).toMatch(TOKEN_PATTERN);
    expect(asObject(payer.personalInfo).complexName).toMatch(TOKEN_PATTERN);
    expect(asObject(payee.personalInfo).complexName).toMatch(TOKEN_PATTERN);
    expect(payer.name).toMatch(TOKEN_PATTERN);
  });

  it('actually changes the value, not merely re-formats it', () => {
    const body = bodyOf('postQuotes', 'start');
    const originalPartyIdentifier = asObject(asObject(body.payer).partyIdInfo).partyIdentifier;

    const result = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));
    if (result.outcome !== 'tokenized') throw new Error('unreachable');

    expect(asObject(asObject(result.body.payer).partyIdInfo).partyIdentifier).not.toBe(originalPartyIdentifier);
  });

  it('tokenizes the payee legal name (F-28: added to the Fields-to-Tokenize table alongside payer.name)', () => {
    const body = bodyOf('postQuotes', 'start');
    const originalPayeePersonalInfo = asObject(body.payee).personalInfo;

    const result = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));
    if (result.outcome !== 'tokenized') throw new Error('unreachable');

    expect(asObject(result.body.payee).personalInfo).not.toEqual(originalPayeePersonalInfo);
    expect(asObject(asObject(result.body.payee).personalInfo).complexName).toMatch(TOKEN_PATTERN);
  });

  it('tokenizes the payer display name (F-28) - a separate field from personalInfo.complexName, both identify the same person', () => {
    const body = bodyOf('postQuotes', 'start');
    const originalPayerName = asObject(body.payer).name;

    const result = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));
    if (result.outcome !== 'tokenized') throw new Error('unreachable');

    expect(asObject(result.body.payer).name).not.toBe(originalPayerName);
    expect(asObject(result.body.payer).name).toMatch(TOKEN_PATTERN);
  });

  it('leaves the payee display name path untouched when absent - "where present" applies the same way a payer.name row already does', () => {
    const body = bodyOf('postQuotes', 'start');
    expect(asObject(body.payee).name).toBeUndefined(); // this capture's payee carries no display name

    const result = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));
    if (result.outcome !== 'tokenized') throw new Error('unreachable');

    expect(asObject(result.body.payee).name).toBeUndefined();
  });

  it('never touches the transaction amount - the regression case, not just a positive one', () => {
    const body = bodyOf('postQuotes', 'start');
    const originalAmount = body.amount;
    const originalAmountType = body.amountType;

    const result = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));
    if (result.outcome !== 'tokenized') throw new Error('unreachable');

    expect(result.body.amount).toEqual(originalAmount);
    expect(result.body.amountType).toBe(originalAmountType);
  });

  it('leaves quoteId/transactionId/transactionType untouched - not in the Fields-to-Tokenize table', () => {
    const body = bodyOf('postQuotes', 'start');

    const result = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));
    if (result.outcome !== 'tokenized') throw new Error('unreachable');

    expect(result.body.quoteId).toBe(body.quoteId);
    expect(result.body.transactionId).toBe(body.transactionId);
    expect(result.body.transactionType).toEqual(body.transactionType);
  });

  it('is deterministic across repeat calls on the same real record', () => {
    const body = bodyOf('postQuotes', 'start');

    const first = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));
    const second = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));
    if (first.outcome !== 'tokenized' || second.outcome !== 'tokenized') throw new Error('unreachable');

    expect(asObject(asObject(first.body.payer).partyIdInfo).partyIdentifier).toBe(
      asObject(asObject(second.body.payer).partyIdInfo).partyIdentifier,
    );
  });

  it('does not mutate the caller-supplied body', () => {
    const body = bodyOf('postQuotes', 'start');
    const snapshot = JSON.parse(JSON.stringify(body)) as unknown;

    tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));

    expect(body).toEqual(snapshot);
  });

  it('reports secret-unavailable, with a reason, when the secret store has nothing loaded - the fail-closed default (plan.md §7.1 #1)', () => {
    const body = bodyOf('postQuotes', 'start');

    const result = tokenizeBody(body, 'QUOTE', buildSecretStore(undefined));

    expect(result).toEqual({ outcome: 'secret-unavailable', reason: expect.any(String) });
  });

  it('the quote callback leg (putQuotesByID) has no Fields-to-Tokenize paths present, ilpPacket included - passes through unchanged (D6, never decoded)', () => {
    const body = bodyOf('putQuotesByID', 'start');

    const result = tokenizeBody(body, 'QUOTE', buildSecretStore(SECRET));

    expect(result).toEqual({ outcome: 'tokenized', body });
    if (result.outcome === 'tokenized') expect(result.body).toBe(body); // same reference - nothing matched, nothing was cloned
  });
});

describe('tokenizeBody - FXQUOTE', () => {
  it('a real FX-quote capture carries no partyIdInfo at all - confirmed against every one of 96 FXQUOTE records across raw_export_500.json, zero matches - so the body passes through unchanged', () => {
    const body = bodyOf('postFxQuotes', 'start');

    const result = tokenizeBody(body, 'FXQUOTE', buildSecretStore(SECRET));

    expect(result).toEqual({ outcome: 'tokenized', body });
  });

  it('still never touches conversionRequestId, conversionTerms or either amount field', () => {
    const body = bodyOf('postFxQuotes', 'start');
    const original = JSON.parse(JSON.stringify(body)) as unknown;

    const result = tokenizeBody(body, 'FXQUOTE', buildSecretStore(SECRET));
    if (result.outcome !== 'tokenized') throw new Error('unreachable');

    expect(result.body).toEqual(original);
  });

  it('consults the secret store even when no field ends up matching - a secret outage must be visible for every FXQUOTE record, not only ones that happen to carry a party field', () => {
    const body = bodyOf('postFxQuotes', 'start');
    const secretStore = { getSecret: jest.fn().mockReturnValue({ outcome: 'unavailable', reason: 'down' }) };

    const result = tokenizeBody(body, 'FXQUOTE', secretStore);

    expect(secretStore.getSecret).toHaveBeenCalled();
    expect(result).toEqual({ outcome: 'secret-unavailable', reason: 'down' });
  });

  it('would tokenize a payer/payee partyIdInfo field per "where present" (cch-pii-user-stories.md) if one ever appeared - proven directly against the path-walking mechanism, since no real capture exercises this branch (see the finding above)', () => {
    const body: Record<string, unknown> = {
      conversionRequestId: 'x',
      payer: { partyIdInfo: { partyIdentifier: '+260976001234' } },
      payee: { partyIdInfo: { partyIdentifier: '+256772345678' } },
    };

    const result = tokenizeBody(body, 'FXQUOTE', buildSecretStore(SECRET));
    if (result.outcome !== 'tokenized') throw new Error('unreachable');

    expect(asObject(asObject(result.body.payer).partyIdInfo).partyIdentifier).toMatch(TOKEN_PATTERN);
    expect(asObject(asObject(result.body.payee).partyIdInfo).partyIdentifier).toMatch(TOKEN_PATTERN);
  });
});

describe('tokenizeBody - TRANSFER / FXTRANSFER (the ILP exemption)', () => {
  const realBody = (eventType: 'TRANSFER' | 'FXTRANSFER'): Record<string, unknown> =>
    eventType === 'TRANSFER' ? bodyOf('prepareTransfer', 'start') : bodyOf('prepareFxTransfer', 'start');

  it.each<EventType>(['TRANSFER', 'FXTRANSFER'])(
    '%s: the body passes through completely unchanged, same reference - every PII field for this event type lives inside the ILP packet, which is never decoded here (D6)',
    (eventType) => {
      const body = realBody(eventType as 'TRANSFER' | 'FXTRANSFER');

      const result = tokenizeBody(body, eventType, buildSecretStore(SECRET));

      expect(result).toEqual({ outcome: 'tokenized', body });
      if (result.outcome === 'tokenized') expect(result.body).toBe(body);
    },
  );

  it.each<EventType>(['TRANSFER', 'FXTRANSFER'])(
    '%s: never consults the secret store - there is nothing in this body this story protects, confirmed against a real capture (amount/condition/ilpPacket or FSP ids only, no partyIdInfo)',
    (eventType) => {
      const body = realBody(eventType as 'TRANSFER' | 'FXTRANSFER');
      const secretStore = { getSecret: jest.fn() };

      tokenizeBody(body, eventType, secretStore);

      expect(secretStore.getSecret).not.toHaveBeenCalled();
    },
  );

  it('even a secret-unavailable store never surfaces as a failure for TRANSFER/FXTRANSFER, since the store is never reached', () => {
    const body = realBody('TRANSFER');

    const result = tokenizeBody(body, 'TRANSFER', buildSecretStore(undefined));

    expect(result.outcome).toBe('tokenized');
  });
});
