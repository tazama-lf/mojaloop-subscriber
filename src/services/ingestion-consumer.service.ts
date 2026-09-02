// SPDX-License-Identifier: Apache-2.0
import { processRecord } from './ingestion.service';
import type { ConsumedMessage, KafkaConnection, MessageHandler } from '../interfaces/kafka.interface';
import type { Logger } from '../interfaces/logger.interface';

/**
 * Wires the pure per-record decision (`processRecord`, `ingestion.service.ts`)
 * to the two I/O effects Phase 2 owns: logging the outcome, and advancing
 * the Kafka offset. "Orchestration where it must be" - the other half of
 * `services/`'s job alongside pure functions (engineering-rules.md §2.1).
 * `processRecord` stays pure precisely so *this* is what changes when
 * Phase 3/5 add envelope construction and PPA dispatch, not the decision
 * logic itself.
 *
 * **The offset is advanced unconditionally here - forwarded or skipped
 * alike.** This is Phase 2's own scope, not the system's final rule: N1
 * ("commit only on PPA HTTP 200", engineering-rules.md §1) governs once
 * Phase 5 adds delivery. Until then nothing exists whose failure would need
 * the offset held back for - there is no dispatch to retry or pause for -
 * so advancing after every decision is the honest behaviour for what this
 * phase actually does, not a preview of the final one. This function's own
 * signature is exactly where that changes: Phase 5 replaces the
 * unconditional `advance` below with the retry/pause state machine
 * (US-MLA-07), reading `Pick<KafkaConnection, 'advance'>` becomes the fuller
 * port.
 *
 * **No dedicated alert channel exists yet** (Phase 6, plan.md §9) - an
 * `unreadable` outcome logs at `error`, which is the honest interim
 * equivalent of "log, alert" (plan.md §5) until one does; this is not
 * claimed as a wired alert.
 */
export const createIngestionHandler =
  (kafka: Pick<KafkaConnection, 'advance'>, logger: Logger): MessageHandler =>
  async (message: ConsumedMessage): Promise<void> => {
    try {
      logOutcome(message, logger);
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

const logOutcome = (message: ConsumedMessage, logger: Logger): void => {
  const outcome = processRecord(message.value);
  const at = `partition ${String(message.partition)} offset ${message.offset}`;

  if (outcome.outcome === 'forwarded') {
    logger.log(`Forwarded ${outcome.eventType} at ${at}`, 'ingestion');
    return;
  }

  switch (outcome.reason) {
    case 'unreadable':
      // "log, alert" (plan.md §5) - see the module comment on why this is error-level, not a wired alert.
      logger.error(`Unreadable record at ${at}: ${outcome.detail ?? 'unknown reason'}`, undefined, 'ingestion');
      return;
    case 'fx-quote-rejected':
      // Must not read identically to the debug-level structural skips below (plan.md §5).
      logger.warn(`FX-quote rejected before the primary quote stage at ${at} - no message forwarded`, 'ingestion');
      return;
    case 'unclassifiable':
      // D2's own assumption is zero exceptions in every capture available - a real hit here is worth an operator's attention.
      logger.warn(`Unclassifiable record at ${at}`, 'ingestion');
      return;
    case 'egress':
    case 'party-lookup':
      // Expected, not an error (engineering-rules.md §6.1's "structural skip"): never logged above debug.
      logger.debug(`Skipped (${outcome.reason}) at ${at}`, 'ingestion');
  }
};
