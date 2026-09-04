// SPDX-License-Identifier: Apache-2.0
import { randomUUID } from 'node:crypto';
import { buildEnvelopeFromKafkaValue, type EnvelopePipelineOutcome } from './envelope-pipeline.service';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../interfaces/kafka.interface';
import type { PublicKeyStore } from '../interfaces/jws.interface';
import type { Logger } from '../interfaces/logger.interface';
import type { PiiSecretStore } from '../interfaces/pii.interface';

/**
 * Wires Phase 3's per-record decision (`buildEnvelopeFromKafkaValue`,
 * `envelope-pipeline.service.ts`, itself built on Phase 2's
 * `processRecord`) to the I/O effects this layer owns: generating the two
 * values a pure builder cannot (`correlationId`, `timestamp`), logging the
 * outcome, and advancing the Kafka offset. "Orchestration where it must be"
 * - the other half of `services/`'s job alongside pure functions
 * (engineering-rules.md §2.1). `correlationId` is a fresh UUID per event,
 * **never** `message.key` - Mojoloop's `traceId` is not transaction-scoped
 * (core-knowledge.md §2.6) and V10 (`plan.md` §12) settles UUID over ULID.
 *
 * **The offset is advanced unconditionally here - forwarded or skipped
 * alike.** This is Phase 2/3's own scope, not the system's final rule: N1
 * ("commit only on PPA HTTP 200", engineering-rules.md §1) governs once
 * Phase 5 adds delivery. Until then nothing exists whose failure would need
 * the offset held back for - there is no dispatch to retry or pause for -
 * so advancing after every decision is the honest behaviour for what this
 * phase actually does, not a preview of the final one. Phase 5 replaces the
 * unconditional `advance` below with the retry/pause state machine
 * (US-MLA-07), reading `Pick<KafkaConnection, 'advance'>` becomes the fuller
 * port.
 *
 * **No dedicated alert channel exists yet** (Phase 6, plan.md §9) - a
 * missing/invalid signature logs at `error` with a `SECURITY` marker, which
 * is the honest interim equivalent of US-MLA-05's "security log, alert
 * raised" until a real alert channel exists; this is not claimed as a wired
 * alert.
 */
export const createIngestionHandler =
  (kafka: Pick<KafkaConnection, 'advance'>, logger: Logger, keyStore: PublicKeyStore, secretStore: PiiSecretStore): MessageHandler =>
  async (message: ConsumedMessage): Promise<void> => {
    try {
      logOutcome(message, logger, keyStore, secretStore);
      await kafka.advance(message.partition, message.offset);
    } catch (err) {
      // The port's own contract (`kafka.interface.ts`): onMessage must
      // never let an exception escape. An advance failure here is a broker
      // problem, not a record problem - surfaced loudly, not retried by
      // this handler (kafkajs's own reconnect logic, Phase 0, is what
      // recovers the connection; this handler has no retry loop of its own
      // to run).
      logger.error(`Unhandled failure processing partition ${String(message.partition)} offset ${message.offset}`, err, 'ingestion');
    }
  };

type SkippedOutcome = Extract<EnvelopePipelineOutcome, { outcome: 'skipped' }>;

/**
 * Phase 2's own five reasons (`ingestion.service.ts`) - unchanged from
 * before this story. `outcome.detail` is interpolated directly below, with
 * no `?? 'fallback'`: `EnvelopePipelineOutcome`'s `detail` field is optional
 * at the *type* level (shared across every skip reason), but `'unreadable'`
 * specifically always supplies one - both of `processRecord`'s own
 * construction sites (`ingestion.service.ts`) set `detail` unconditionally.
 * A fallback for a case that cannot occur is dead code
 * (engineering-rules.md §5) - the same finding this story's own
 * `pii-secret.client.ts` and `tokenization.service.ts` already act on.
 */
const logIngestionSkip = (outcome: SkippedOutcome, at: string, logger: Logger): void => {
  switch (outcome.reason) {
    case 'unreadable':
      // "log, alert" (plan.md §5) - see the module comment on why this is error-level, not a wired alert.
      logger.error(`Unreadable record at ${at}: ${outcome.detail}`, undefined, 'ingestion');
      return;
    case 'fx-quote-rejected':
      // Must not read identically to the debug-level structural skips below (plan.md §5).
      logger.warn(`FX-quote rejected before the primary quote stage at ${at} - no message forwarded`, 'ingestion');
      return;
    case 'unclassifiable':
      // D2's own assumption is zero exceptions in every capture available - a real hit here is worth an operator's attention.
      logger.warn(`Unclassifiable record at ${at}`, 'ingestion');
      return;
    default:
      // 'egress' | 'party-lookup' - expected, not an error
      // (engineering-rules.md §6.1's "structural skip"): never logged above debug.
      logger.debug(`Skipped (${outcome.reason}) at ${at}`, 'ingestion');
  }
};

/**
 * Phase 3/4's own five reasons (`envelope-pipeline.service.ts`) -
 * `pii-secret-unavailable` new in this story. As above, `detail` is
 * interpolated with no `?? 'fallback'`: every construction site in
 * `envelope-pipeline.service.ts` for the five reasons handled below
 * (`verification.reason`, `tokenized.reason`, `built.detail`,
 * `JSON.stringify(schemaResult.errors)`) supplies a required `string`, never
 * `undefined` - a fallback for a case none of them can produce is dead code
 * (engineering-rules.md §5), the same finding `logIngestionSkip` above acts
 * on.
 */
const logEnvelopeSkip = (outcome: SkippedOutcome, at: string, logger: Logger): void => {
  switch (outcome.reason) {
    case 'missing-signature':
      // US-MLA-05 AC: "logged as a security event, alert raised" - `SECURITY`
      // marks the log line so it is greppable/routable distinctly from an
      // ordinary error, pending Phase 6's real alert channel (plan.md §9).
      logger.error(`SECURITY: missing FSPIOP-Signature at ${at}`, undefined, 'ingestion');
      return;
    case 'invalid-signature':
      // Same permanent-failure, security-alert shape as a missing header
      // (US-MLA-05 AC) - key mismatch and tampered body are not
      // distinguished from each other in the alert, only from a
      // key-source outage (below), which is the one distinction this
      // story requires.
      logger.error(`SECURITY: invalid FSPIOP-Signature at ${at}: ${outcome.detail}`, undefined, 'ingestion');
      return;
    case 'key-source-unavailable':
      // Deliberately NOT logged as a security event: this is an
      // infrastructure fault, not evidence of a forged or tampered event.
      // Conflating the two is exactly the failure mode US-MLA-05 names -
      // an outage silently manifesting as "every event has an invalid
      // signature."
      logger.error(`Public-key store unavailable at ${at}: ${outcome.detail}`, undefined, 'ingestion');
      return;
    case 'pii-secret-unavailable':
      // Deliberately NOT logged as a security event, same reasoning as
      // key-source-unavailable above: an unloaded secret is an
      // infrastructure fault, not evidence of a forged event. This line is
      // the interim form of the tokenization-failure-rate metric
      // core-knowledge.md §4.3 requires - Phase 6 gives it a real one. Build
      // fails closed by default (`plan.md` §7.1 #1): an event landing here
      // was skipped, never forwarded with raw PII, so this counts blocked
      // events, not leaked ones.
      logger.error(`PII secret store unavailable at ${at}: ${outcome.detail}`, undefined, 'ingestion');
      return;
    case 'incomplete-envelope':
      logger.error(`Incomplete envelope at ${at}: ${outcome.detail}`, undefined, 'ingestion');
      return;
    default:
      // 'invalid-envelope-schema' - not expected to ever fire; see
      // envelope-pipeline.service.ts's own comment on why this check is
      // defensive, not load-bearing.
      logger.error(`Envelope failed schema validation at ${at}: ${outcome.detail}`, undefined, 'ingestion');
  }
};

const PHASE_2_SKIP_REASONS: ReadonlySet<string> = new Set(['unreadable', 'fx-quote-rejected', 'unclassifiable', 'egress', 'party-lookup']);

const logOutcome = (message: ConsumedMessage, logger: Logger, keyStore: PublicKeyStore, secretStore: PiiSecretStore): void => {
  const outcome = buildEnvelopeFromKafkaValue(message.value, {
    keyStore,
    secretStore,
    correlationId: randomUUID(),
    timestamp: new Date().toISOString(),
  });
  const at = `partition ${String(message.partition)} offset ${message.offset}`;

  if (outcome.outcome === 'forwarded') {
    logger.log(`Forwarded ${outcome.envelope.eventType} (id=${outcome.envelope.id}) at ${at}`, 'ingestion');
    return;
  }

  if (PHASE_2_SKIP_REASONS.has(outcome.reason)) {
    logIngestionSkip(outcome, at, logger);
    return;
  }
  logEnvelopeSkip(outcome, at, logger);
};
