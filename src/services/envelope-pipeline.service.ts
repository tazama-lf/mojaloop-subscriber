// SPDX-License-Identifier: Apache-2.0
import { buildEnvelope } from './envelope-builder.service';
import { validateEnvelopeSchema } from './envelope-schema-validator.service';
import { processRecord, type SkipReason } from './ingestion.service';
import { verifyJws } from './jws-verification.service';
import { tokenizeBody } from './tokenization.service';
import type { EventEnvelope, EventType } from '../interfaces/event-envelope.interface';
import type { PublicKeyStore } from '../interfaces/jws.interface';
import type { PiiSecretStore } from '../interfaces/pii.interface';

/**
 * Tokenization runs strictly after `verifyJws` succeeds and strictly before `buildEnvelope` -
 * never reordered. A genuine DFSP signature is computed over the real, untokenized bytes.
 */

/** Extends Phase 2's five-reason `SkipReason` with the five new ways this phase can decline to forward a record. */
export type EnvelopeSkipReason =
  | SkipReason
  | 'missing-signature'
  | 'invalid-signature'
  | 'key-source-unavailable'
  | 'pii-secret-unavailable'
  | 'incomplete-envelope'
  | 'invalid-envelope-schema';

/** `eventType` on the `skipped` branch is optional, not required: the five reasons `processRecord` returns unchanged fire before classification ever resolves an `eventType`, so there's genuinely nothing to attach for them. */
export type EnvelopePipelineOutcome =
  | { readonly outcome: 'forwarded'; readonly envelope: EventEnvelope }
  | { readonly outcome: 'skipped'; readonly reason: EnvelopeSkipReason; readonly detail?: string; readonly eventType?: EventType };

export interface EnvelopePipelineDeps {
  readonly keyStore: PublicKeyStore;
  readonly secretStore: PiiSecretStore;
  readonly correlationId: string;
  readonly timestamp: string;
  /** Testing-only bypass (JWS_VALIDATION_DISABLED). `verifyJws` is skipped entirely when `true`. */
  readonly jwsValidationDisabled: boolean;
}

export const buildEnvelopeFromKafkaValue = (value: string | null, deps: EnvelopePipelineDeps): EnvelopePipelineOutcome => {
  const ingested = processRecord(value);
  if (ingested.outcome === 'skipped') {
    return ingested;
  }

  const { record, eventType, body } = ingested;

  // No exemption applies to any event type when enabled - `verifyJws` runs for every `forwarded`
  // outcome Phase 2 produces, unless the testing-only JWS_VALIDATION_DISABLED bypass is active.
  if (!deps.jwsValidationDisabled) {
    const verification = verifyJws(record, body, deps.keyStore);
    if (verification.outcome === 'missing-signature') {
      return { outcome: 'skipped', reason: 'missing-signature', eventType };
    }
    if (verification.outcome === 'key-unavailable') {
      return { outcome: 'skipped', reason: 'key-source-unavailable', detail: verification.reason, eventType };
    }
    if (verification.outcome === 'invalid-signature') {
      return { outcome: 'skipped', reason: 'invalid-signature', detail: verification.reason, eventType };
    }
  }

  // Fail-closed, always: a secret unavailable here never forwards the event with raw PII.
  const tokenized = tokenizeBody(body, eventType, deps.secretStore);
  if (tokenized.outcome === 'secret-unavailable') {
    return { outcome: 'skipped', reason: 'pii-secret-unavailable', detail: tokenized.reason, eventType };
  }

  const built = buildEnvelope({ record, eventType, body: tokenized.body, correlationId: deps.correlationId, timestamp: deps.timestamp });
  if (built.outcome === 'incomplete') {
    return { outcome: 'skipped', reason: 'incomplete-envelope', detail: built.detail, eventType };
  }

  // Defensive, not expected to fire: `buildEnvelope`'s own completeness check already enforces everything the schema requires.
  const schemaResult = validateEnvelopeSchema(built.envelope);
  if (!schemaResult.valid) {
    return { outcome: 'skipped', reason: 'invalid-envelope-schema', detail: JSON.stringify(schemaResult.errors), eventType };
  }

  return { outcome: 'forwarded', envelope: built.envelope };
};
