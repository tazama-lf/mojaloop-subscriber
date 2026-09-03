// SPDX-License-Identifier: Apache-2.0
import { buildEnvelope } from './envelope-builder.service';
import { validateEnvelopeSchema } from './envelope-schema-validator.service';
import { processRecord, type SkipReason } from './ingestion.service';
import { verifyJws } from './jws-verification.service';
import type { EventEnvelope } from '../interfaces/event-envelope.interface';
import type { PublicKeyStore } from '../interfaces/jws.interface';

/**
 * Phase 3's own per-record decision, composed on top of Phase 2's
 * `processRecord` rather than inside it - `ingestion.service.ts`'s module
 * comment is explicit that `processRecord` "stops exactly where Phase 2
 * stops" so it stays untouched here. This is the pipeline's steps 5-7
 * (core-knowledge.md §3.2): **JWS validation before envelope construction**,
 * matching the diagram's own ordering (step 5 precedes step 7 - step 6,
 * PII tokenization, is Phase 4's and does not exist yet, so nothing sits
 * between them today).
 *
 * ```
 * processRecord (Phase 2) ──▶ VALIDATE JWS ──▶ build envelope ──▶ schema check ──▶ forwarded
 * ```
 *
 * `correlationId` and `timestamp` are supplied by the caller, not generated
 * here, so this function stays pure and every other step (`verifyJws`,
 * `buildEnvelope`, `validateEnvelopeSchema`) is a pure function taking data
 * and returning data (engineering-rules.md §3, §5) - only `keyStore` is a
 * port reaching outside the process, and even that is a synchronous,
 * in-memory lookup (`public-key-store.client.ts`), never awaited here.
 */

/**
 * Extends Phase 2's five-reason `SkipReason` with the four new ways Phase 3
 * itself can decline to forward a record. Kept as a distinct exported union
 * rather than folded into `SkipReason` - `ingestion.service.ts`'s own
 * comment is explicit that its five reasons are "five, and only five" for
 * *that* phase's scope; this phase adds to the list at its own layer instead
 * of rewriting a contract Phase 2's own tests already pin.
 */
export type EnvelopeSkipReason =
  SkipReason | 'missing-signature' | 'invalid-signature' | 'key-source-unavailable' | 'incomplete-envelope' | 'invalid-envelope-schema';

export type EnvelopePipelineOutcome =
  | { readonly outcome: 'forwarded'; readonly envelope: EventEnvelope }
  | { readonly outcome: 'skipped'; readonly reason: EnvelopeSkipReason; readonly detail?: string };

export interface EnvelopePipelineDeps {
  readonly keyStore: PublicKeyStore;
  readonly correlationId: string;
  readonly timestamp: string;
}

export const buildEnvelopeFromKafkaValue = (value: string | null, deps: EnvelopePipelineDeps): EnvelopePipelineOutcome => {
  const ingested = processRecord(value);
  if (ingested.outcome === 'skipped') {
    return ingested;
  }

  const { record, eventType, body } = ingested;

  // US-MLA-05: no exemption applies to any event type, including the
  // TRANSFER fulfil/final-state leg - `verifyJws` is called unconditionally
  // for every `forwarded` outcome Phase 2 produces.
  const verification = verifyJws(record, body, deps.keyStore);
  if (verification.outcome === 'missing-signature') {
    return { outcome: 'skipped', reason: 'missing-signature' };
  }
  if (verification.outcome === 'key-unavailable') {
    return { outcome: 'skipped', reason: 'key-source-unavailable', detail: verification.reason };
  }
  if (verification.outcome === 'invalid-signature') {
    return { outcome: 'skipped', reason: 'invalid-signature', detail: verification.reason };
  }

  const built = buildEnvelope({ record, eventType, body, correlationId: deps.correlationId, timestamp: deps.timestamp });
  if (built.outcome === 'incomplete') {
    return { outcome: 'skipped', reason: 'incomplete-envelope', detail: built.detail };
  }

  // Defensive, not expected to ever fire: `buildEnvelope`'s own completeness
  // check already enforces everything the schema requires. Proves the
  // contract holds rather than assuming it (`plan.md` §6's checklist item),
  // and is the one path shared verbatim with `ppa-stub`'s own validation.
  const schemaResult = validateEnvelopeSchema(built.envelope);
  if (!schemaResult.valid) {
    return { outcome: 'skipped', reason: 'invalid-envelope-schema', detail: JSON.stringify(schemaResult.errors) };
  }

  return { outcome: 'forwarded', envelope: built.envelope };
};
