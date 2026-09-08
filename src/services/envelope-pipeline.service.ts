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
 * Phase 3/4's own per-record decision, composed on top of Phase 2's
 * `processRecord` rather than inside it - `ingestion.service.ts`'s module
 * comment is explicit that `processRecord` "stops exactly where Phase 2
 * stops" so it stays untouched here. This is the pipeline's steps 5-7
 * (core-knowledge.md §3.2): **JWS validation, then PII tokenization, then
 * envelope construction** - matching the diagram's own ordering exactly.
 *
 * ```
 * processRecord (Phase 2) ──▶ VALIDATE JWS ──▶ TOKENIZE PII ──▶ build envelope ──▶ schema check ──▶ forwarded
 * ```
 *
 * **N3 / core-knowledge.md §3.2: tokenization runs strictly after `verifyJws`
 * succeeds and strictly before `buildEnvelope` is called - never reordered.**
 * `verifyJws` below is given `body` exactly as `processRecord` produced it;
 * `tokenizeBody` is never reached at all unless that check already passed,
 * and its output - never the original `body` - is what `buildEnvelope`
 * receives. Moving the `tokenizeBody` call ahead of `verifyJws` would feed
 * `verifyJws` an already-tokenized payload, which a genuine DFSP signature
 * (computed over the real, untokenized bytes) can never match -
 * `envelope-pipeline.service.test.ts`'s ordering test proves exactly this.
 *
 * `correlationId` and `timestamp` are supplied by the caller, not generated
 * here, so this function stays pure and every other step (`verifyJws`,
 * `tokenizeBody`, `buildEnvelope`, `validateEnvelopeSchema`) is a pure
 * function taking data and returning data (engineering-rules.md §3, §5) -
 * only `keyStore` and `secretStore` are ports reaching outside the process,
 * and both are synchronous, in-memory lookups (`public-key-store.client.ts`,
 * `pii-secret.client.ts`), never awaited here.
 */

/**
 * Extends Phase 2's five-reason `SkipReason` with the five new ways Phase
 * 3/4 can decline to forward a record. Kept as a distinct exported union
 * rather than folded into `SkipReason` - `ingestion.service.ts`'s own
 * comment is explicit that its five reasons are "five, and only five" for
 * *that* phase's scope; this phase adds to the list at its own layer instead
 * of rewriting a contract Phase 2's own tests already pin.
 */
export type EnvelopeSkipReason =
  | SkipReason
  | 'missing-signature'
  | 'invalid-signature'
  | 'key-source-unavailable'
  | 'pii-secret-unavailable'
  | 'incomplete-envelope'
  | 'invalid-envelope-schema';

/**
 * **`eventType` on the `skipped` branch — Phase 6 addition (`plan.md` §9:
 * "every line carries `correlationId`, `eventType`, and the pipeline
 * step").** Confirmed absent by inspection before this phase started
 * (`continue - before phase 6.md` §1): classification (Phase 2) always
 * resolves `eventType` before this function's own JWS/PII/envelope checks
 * run, but the five reasons *this* function's own branches return
 * (`missing-signature` through `invalid-envelope-schema`) previously
 * discarded it on the way out, even though every one of them fires strictly
 * after `eventType` was already known - it was a plumbing gap, not a
 * genuine unknown. **Deliberately optional, not required**: the five
 * reasons `processRecord` (Phase 2) returns unchanged through this
 * function's own early `return ingested` - `unreadable`, `fx-quote-rejected`,
 * `egress`, `party-lookup`, `unclassifiable` - fire *before* classification
 * ever resolves an `eventType`, so there is genuinely nothing to attach for
 * them; making the field required would force a fabricated value into
 * exactly the branch this document's own module comment already flags as
 * "a metrics-granularity question for Phase 6" (`ingestion.service.ts`).
 */
export type EnvelopePipelineOutcome =
  | { readonly outcome: 'forwarded'; readonly envelope: EventEnvelope }
  | { readonly outcome: 'skipped'; readonly reason: EnvelopeSkipReason; readonly detail?: string; readonly eventType?: EventType };

export interface EnvelopePipelineDeps {
  readonly keyStore: PublicKeyStore;
  readonly secretStore: PiiSecretStore;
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
    return { outcome: 'skipped', reason: 'missing-signature', eventType };
  }
  if (verification.outcome === 'key-unavailable') {
    return { outcome: 'skipped', reason: 'key-source-unavailable', detail: verification.reason, eventType };
  }
  if (verification.outcome === 'invalid-signature') {
    return { outcome: 'skipped', reason: 'invalid-signature', detail: verification.reason, eventType };
  }

  // core-knowledge.md §3.2 step 6, reached only once step 5 (above) has
  // already succeeded (N3). Fail-closed, always: a secret unavailable at
  // this point never forwards the event with raw PII - this pure function
  // only ever reports the fact, unconditionally, as `pii-secret-unavailable`.
  // COMESA's fail-mode answer (`plan.md` §7.1 #1) - retry, don't skip
  // permanently - is a change to what the *caller* does with this outcome
  // (`ingestion-consumer.service.ts`'s retry/park/breaker path), not to this
  // branch or this function's own classification, which stays a single,
  // synchronous decision per call either way.
  const tokenized = tokenizeBody(body, eventType, deps.secretStore);
  if (tokenized.outcome === 'secret-unavailable') {
    return { outcome: 'skipped', reason: 'pii-secret-unavailable', detail: tokenized.reason, eventType };
  }

  const built = buildEnvelope({ record, eventType, body: tokenized.body, correlationId: deps.correlationId, timestamp: deps.timestamp });
  if (built.outcome === 'incomplete') {
    return { outcome: 'skipped', reason: 'incomplete-envelope', detail: built.detail, eventType };
  }

  // Defensive, not expected to ever fire: `buildEnvelope`'s own completeness
  // check already enforces everything the schema requires. Proves the
  // contract holds rather than assuming it (`plan.md` §6's checklist item),
  // and is the one path shared verbatim with `ppa-stub`'s own validation.
  const schemaResult = validateEnvelopeSchema(built.envelope);
  if (!schemaResult.valid) {
    return { outcome: 'skipped', reason: 'invalid-envelope-schema', detail: JSON.stringify(schemaResult.errors), eventType };
  }

  return { outcome: 'forwarded', envelope: built.envelope };
};
