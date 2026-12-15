// SPDX-License-Identifier: Apache-2.0
import { logPpaPermanentRejection, maskEnvelopeForLog, type LogDeps } from '../src/services/ingestion-outcome-logging.service';
import { TOKEN_PREFIX } from '../src/services/tokenization.service';
import type { EventEnvelope } from '../src/interfaces/event-envelope.interface';
import type { Alert } from '../src/interfaces/alert.interface';
import type { Logger } from '../src/interfaces/logger.interface';
import type { Metrics } from '../src/interfaces/metrics.interface';
import type { PpaDeliveryResult } from '../src/interfaces/ppa.interface';

const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });

const buildMetrics = (): jest.Mocked<Metrics> =>
  ({
    incrementRejection: jest.fn(),
  }) as unknown as jest.Mocked<Metrics>;

const buildAlert = (): jest.Mocked<Alert> =>
  ({
    raiseRejectionAlert: jest.fn(),
  }) as unknown as jest.Mocked<Alert>;

const buildEnvelope = (body: Record<string, unknown>, eventType: EventEnvelope['eventType'] = 'QUOTE'): EventEnvelope => ({
  msgType: 'request',
  eventType,
  id: 'quote-1',
  correlationId: 'corr-1',
  'fspiop-source': 'test-zmw-dfsp',
  'fspiop-destination': 'test-mwk-dfsp',
  body,
  timestamp: '2026-09-24T00:00:00.000Z',
});

describe('maskEnvelopeForLog', () => {
  it('redacts a raw (never-tokenized) partyIdentifier, but leaves an already-tokenized one untouched', () => {
    const tokenized = `${TOKEN_PREFIX}abc123`;
    const envelope = buildEnvelope({
      payer: { partyIdInfo: { partyIdentifier: '+260976001234' } },
      payee: { partyIdInfo: { partyIdentifier: tokenized } },
    });

    const masked = maskEnvelopeForLog(envelope);

    const payer = masked.body.payer as Record<string, unknown>;
    const payee = masked.body.payee as Record<string, unknown>;
    expect((payer.partyIdInfo as Record<string, unknown>).partyIdentifier).toBe('<redacted partyIdentifier>');
    expect((payee.partyIdInfo as Record<string, unknown>).partyIdentifier).toBe(tokenized);
  });

  it('redacts personalInfo whole, including a legal name and date of birth never covered by tokenization', () => {
    const envelope = buildEnvelope({
      payer: { personalInfo: { complexName: { firstName: 'Real', lastName: 'Name' } } },
      payee: { personalInfo: { complexName: { firstName: 'Also', lastName: 'Real' }, dateOfBirth: '1990-01-01' } },
    });

    const masked = maskEnvelopeForLog(envelope);

    expect((masked.body.payer as Record<string, unknown>).personalInfo).toBe('<redacted personalInfo>');
    expect((masked.body.payee as Record<string, unknown>).personalInfo).toBe('<redacted personalInfo>');
    expect(JSON.stringify(masked)).not.toContain('Real');
    expect(JSON.stringify(masked)).not.toContain('1990-01-01');
  });

  it('redacts the ILP packet - exempt from tokenization by design, so it reaches this function in cleartext', () => {
    const envelope = buildEnvelope({ ilpPacket: 'a-real-base64-encoded-packet-with-embedded-identity' }, 'TRANSFER');

    const masked = maskEnvelopeForLog(envelope);

    expect(masked.body.ilpPacket).toBe('<redacted ilpPacket>');
    expect(JSON.stringify(masked)).not.toContain('a-real-base64-encoded-packet-with-embedded-identity');
  });

  it('leaves every non-PII body field untouched - amounts, currencies, ids, headers stay diagnosable', () => {
    const envelope = buildEnvelope({
      amount: { amount: '100', currency: 'ZMW' },
      transactionType: { scenario: 'TRANSFER' },
    });

    const masked = maskEnvelopeForLog(envelope);

    expect(masked.body).toEqual(envelope.body);
    expect(masked.id).toBe(envelope.id);
    expect(masked.correlationId).toBe(envelope.correlationId);
    expect(masked.eventType).toBe(envelope.eventType);
  });

  it('does not mutate the original envelope - deliver() must still send the real, unmasked body to PPA', () => {
    const envelope = buildEnvelope({ payer: { partyIdInfo: { partyIdentifier: '+260976001234' } } });

    maskEnvelopeForLog(envelope);

    expect((envelope.body.payer as Record<string, unknown>).partyIdInfo).toEqual({ partyIdentifier: '+260976001234' });
  });

  it('is a no-op on a body with no payer, payee, or ilpPacket at all - a party lookup or FX-only body passes through unchanged', () => {
    const envelope = buildEnvelope({ conversionId: 'conv-1' });

    const masked = maskEnvelopeForLog(envelope);

    expect(masked.body).toEqual({ conversionId: 'conv-1' });
  });

  it('handles a payer/payee present but carrying neither personalInfo nor partyIdInfo - nothing to redact, the object passes through', () => {
    const envelope = buildEnvelope({ payer: { somethingElse: 'value' } });

    const masked = maskEnvelopeForLog(envelope);

    expect(masked.body.payer).toEqual({ somethingElse: 'value' });
  });

  it('leaves payer/payee untouched if either is present but not an object (a malformed record) - nothing to mask, not a throw', () => {
    const envelope = buildEnvelope({ payer: 'not-an-object', payee: null });

    const masked = maskEnvelopeForLog(envelope);

    expect(masked.body.payer).toBe('not-an-object');
    expect(masked.body.payee).toBeNull();
  });

  it('leaves partyIdInfo untouched if present but not an object - nothing to mask, not a throw', () => {
    const envelope = buildEnvelope({ payer: { partyIdInfo: 'not-an-object' } });

    const masked = maskEnvelopeForLog(envelope);

    expect((masked.body.payer as Record<string, unknown>).partyIdInfo).toBe('not-an-object');
  });
});

describe('logPpaPermanentRejection', () => {
  const buildDeps = (): { deps: LogDeps; logger: jest.Mocked<Logger>; metrics: jest.Mocked<Metrics>; alert: jest.Mocked<Alert> } => {
    const logger = buildLogger();
    const metrics = buildMetrics();
    const alert = buildAlert();
    return { deps: { logger, metrics, alert }, logger, metrics, alert };
  };

  it('logs the masked envelope, not the raw one, when the rejected body carries PII', () => {
    const { deps, logger } = buildDeps();
    const envelope = buildEnvelope({ payer: { partyIdInfo: { partyIdentifier: '+260976001234' } } });
    const delivery: Extract<PpaDeliveryResult, { outcome: 'client-error' }> = { outcome: 'client-error', status: 400, body: '' };

    logPpaPermanentRejection(delivery, envelope, 'partition 2 offset 100', deps);

    const [message] = logger.error.mock.calls[0] as [string];
    expect(message).not.toContain('+260976001234');
    expect(message).toContain('<redacted partyIdentifier>');
    expect(message).toContain('HTTP 400');
  });

  it('increments the client-error rejection metric and raises an alert carrying no part of the body', () => {
    const { deps, metrics, alert } = buildDeps();
    const envelope = buildEnvelope({ payer: { partyIdInfo: { partyIdentifier: '+260976001234' } } });
    const delivery: Extract<PpaDeliveryResult, { outcome: 'client-error' }> = { outcome: 'client-error', status: 400, body: '' };

    logPpaPermanentRejection(delivery, envelope, 'partition 2 offset 100', deps);

    expect(metrics.incrementRejection).toHaveBeenCalledWith('client-error');
    expect(alert.raiseRejectionAlert).toHaveBeenCalledTimes(1);
    const [alertMessage] = alert.raiseRejectionAlert.mock.calls[0] as [string, unknown];
    expect(alertMessage).not.toContain('+260976001234');
    expect(alertMessage).not.toContain('body');
  });
});
