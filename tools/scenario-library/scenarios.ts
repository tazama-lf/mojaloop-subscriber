// SPDX-License-Identifier: Apache-2.0

/**
 * The named scenario library (plan.md §4's final checklist item;
 * environment-simulation.md §1). Every scenario in this file maps to one or
 * more acceptance criteria that has **no other way to be exercised**
 * (environment-simulation.md §3.1) - none here is speculative coverage.
 *
 * Phase 1 builds the mechanism (capture-feeder's flags, ppa-stub's fault
 * modes) and this registry names every scenario against it. Which
 * scenarios can actually *run* end-to-end depends on what else exists:
 * `runnableNow: true` means capture-feeder and/or ppa-stub alone are
 * sufficient today; `false` means the scenario also needs the real MLA
 * pipeline (Phase 2 onward) to observe the behaviour it is meant to prove -
 * the harness pieces it needs are still built and ready the day that
 * pipeline exists (`continue - before harness.md` §7).
 */

export type ScenarioCategory = 'feeder' | 'stub-fault' | 'infra';

export interface Scenario {
  name: string;
  category: ScenarioCategory;
  description: string;
  /** The acceptance criterion / story this scenario is the only route to coverage for. */
  exercises: string;
  runnableNow: boolean;
  /** capture-feeder CLI args, for `category: 'feeder'` scenarios. */
  feederArgs?: string[];
  /** ppa-stub `/control` body, for `category: 'stub-fault'` scenarios. */
  stubControl?: Record<string, unknown>;
  /** What to do for a scenario this tool cannot fully execute today. */
  note?: string;
}

const FIXTURE_01 = '__tests__/fixtures/DRPP_Kafka_E2E_Pack/01_MWK_to_ZMW_PRIMARY/raw_messages.json';
const FIXTURE_SPLIT = '__tests__/fixtures/DRPP_Kafka_E2E_Pack/04_ZMW_to_EGP_partition_split/raw_messages.json';
const FIXTURE_SLICE = '__tests__/fixtures/DRPP_Kafka_E2E_Pack/raw_topic_slice_partition2.json';
const FIXTURE_TRANSFER_REJ = '__tests__/fixtures/curated/transfer-rejections.json';
const FIXTURE_FXQ_REJ = '__tests__/fixtures/curated/fxquote-rejections.json';

export const scenarios: Scenario[] = [
  {
    name: 'happy-path',
    category: 'feeder',
    description: 'A complete, unmodified corridor transaction fed at burst speed.',
    exercises: 'Baseline: canonical selection and classification against a clean transaction (D1, D2).',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_01],
  },
  {
    name: 'partition-split',
    category: 'feeder',
    description:
      'The settlement leg forced onto a delayed partition, deterministically reproducing the real out-of-order arrival seen in 04_ZMW_to_EGP_partition_split.',
    exercises: 'Out-of-order cross-partition arrival (core-knowledge.md §2.6; US-MLA-01 ordering assumptions).',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SPLIT, '--delay-partition', '10=3000ms'],
  },
  {
    name: 'transfer-rejection',
    category: 'feeder',
    description: 'The two curated prepareTransfer + StsRsnInf records - a real rejection, not a duplicate.',
    exercises: 'The D1 payload shape-check for prepareTransfer.',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_TRANSFER_REJ],
  },
  {
    name: 'fxquote-rejection',
    category: 'feeder',
    description: 'All 19 curated FX-quote rejection records (no operation tag, StsRsnInf present).',
    exercises: 'The FX-quote rejection detection default from rejected-events.md §6 Q1.',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_FXQ_REJ],
  },
  {
    name: 'duplicate-record',
    category: 'feeder',
    description: 'Partition-2 slice with record index 10 (putQuotesByID/start) re-emitted immediately after itself.',
    exercises: 'At-least-once delivery / idempotent handling (US-MLA-07; engineering-rules.md §10.2).',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SLICE, '--duplicate', '10'],
  },
  {
    name: 'dropped-record',
    category: 'feeder',
    description: 'Partition-2 slice with every putQuotesByID record omitted.',
    exercises: 'The missing-event path - a leg that never arrives.',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SLICE, '--drop', 'putQuotesByID'],
  },
  {
    name: 'corrupt-record',
    category: 'feeder',
    description: 'Partition-2 slice with record index 0 replaced by malformed JSON.',
    exercises: 'The unreadable-record path: log, alert, advance the offset, never retried (plan.md §5).',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SLICE, '--corrupt', '0'],
  },
  {
    name: 'missing-signature',
    category: 'feeder',
    description: 'Partition-2 slice with record index 15 (prepareTransfer/start) stripped of fspiop-signature.',
    exercises: 'The US-MLA-05 missing/invalid-signature security-alert path.',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SLICE, '--strip-signature', '15'],
  },
  {
    name: 'ppa-503',
    category: 'stub-fault',
    description: 'ppa-stub returns 503 on every business-endpoint call.',
    exercises: 'Back-pressure: offset does not advance, redelivery on recovery (plan.md §8).',
    runnableNow: true,
    stubControl: { mode: '503' },
  },
  {
    name: 'ppa-4xx',
    category: 'stub-fault',
    description: 'ppa-stub returns 400 on every business-endpoint call.',
    exercises: 'Permanent failure: log full envelope, alert, advance - never retried (plan.md §8).',
    runnableNow: true,
    stubControl: { mode: '4xx' },
  },
  {
    name: 'ppa-timeout',
    category: 'stub-fault',
    description: 'ppa-stub never responds to a business-endpoint call.',
    exercises: 'Per-call timeout, configured independently of the retry budget (plan.md §8).',
    runnableNow: true,
    stubControl: { mode: 'timeout' },
  },
  {
    name: 'ppa-flaky',
    category: 'stub-fault',
    description: 'ppa-stub fails roughly half of business-endpoint calls with 500.',
    exercises: 'Retry with genuinely random jitter; retry-exhaustion accumulation toward the breaker threshold N (plan.md §8).',
    runnableNow: true,
    stubControl: { mode: 'flaky' },
  },
  {
    name: 'broker-restart',
    category: 'infra',
    description: 'Restart the Redpanda container mid-feed.',
    exercises:
      'Restart-without-loss and offset-resume-on-restart (US-MLA-01/07) - unprovable at all under the POC demo:replay tool (environment-simulation.md §2).',
    runnableNow: true,
    note: 'The feeder/broker mechanics are runnable now: `docker restart cch-mla-redpanda` mid-feed and confirm the producer reconnects and delivery resumes. Full proof of MLA offset-resume behaviour needs the real consumer (Phase 2, US-MLA-01) reading against this restart.',
  },
  {
    name: 'mla-restart',
    category: 'infra',
    description: 'SIGKILL the MLA process mid-dispatch and restart it.',
    exercises: 'No loss, no duplication, resume from the committed offset (plan.md §5 exit criterion).',
    runnableNow: false,
    note: 'Needs the real MLA consumer and offset-commit logic - Phase 2 onward. The harness (broker + capture-feeder + ppa-stub) this scenario runs against already exists.',
  },
  {
    name: 'two-mla-instances',
    category: 'infra',
    description: 'Two MLA instances in the same consumer group against the 12-partition topic.',
    exercises: 'Group rebalance, no double-processing, no gaps (plan.md §7 exit criterion).',
    runnableNow: true,
    note: [
      'Ran live and passed [2026-09-09, Phase 7 item #4]. The blocker this was marked against - "needs the real MLA consumer group" - was',
      'satisfied when Phase 2 closed; the flag was simply stale, not tracking a real dependency.',
      '',
      'Procedure, as actually run:',
      '  1. npm run build; start instance A (PORT=3001) and instance B (PORT=3002), same KAFKA_GROUP_ID.',
      '  2. Confirm the rebalance: `rpk group describe cch-mla-ingestion` must read STATE Stable, MEMBERS 2,',
      '     with the 12 partitions split 6/6 by the RoundRobinAssigner.',
      '  3. POST /control/reset to ppa-stub (clears fault mode AND the recorder), then feed the 500-record',
      '     export ONCE - never --loop, which would re-emit identical envelopes and destroy the identity check.',
      '  4. Compare tools/ppa-stub/output/received.jsonl against a single-instance baseline of the same feed.',
      '',
      '**The identity key is `id` + `msgType`, not `id` alone.** Verified empirically rather than assumed: the 500-record',
      'export yields 116 envelopes over only 75 distinct `id`s, because D3 makes `id` a per-eventType business identifier',
      'shared by the request and the callback of one leg, which the two-value `msgType` of D4 then separates. `correlationId` cannot',
      'serve here at all - it is minted per processing attempt, so a genuinely double-processed record produces two',
      'distinct values rather than a detectable duplicate.',
      '',
      'Result: A forwarded 66, B forwarded 50, total 116 - both instances did real work, so the test cannot pass with one',
      'instance idle. The received set matched the baseline exactly: no duplicate keys, no gaps, nothing unexpected.',
      '',
      'Also verified under a mid-feed rebalance (SIGKILL of B at t=8s of a 20s feed): all 116 keys still arrived, none lost.',
      'Note the observation trap that cost a false reading first time - after killing an instance, its partitions stay',
      'assigned to the dead member until the session timeout expires (~15s here), and the /metrics of the surviving instance',
      'cannot see them. Poll the BROKER-side `rpk group describe` TOTAL-LAG, not per-instance metrics.',
    ].join('\n'),
  },
];

export function findScenario(name: string): Scenario | undefined {
  return scenarios.find((s) => s.name === name);
}
