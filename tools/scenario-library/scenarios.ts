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

/**
 * What "passes" means for a scenario — the thing the library did not define
 * until Phase 7's exit criterion required it ("every scenario in the Phase 1
 * library **passes**, unattended, in CI, from a cold start"). Before this,
 * `npm run scenario -- <name>` only ever *set up* a condition and returned 0
 * whatever happened, so no scenario could pass or fail in any checkable
 * sense.
 *
 * Expectations are stated as **floors, not exact equalities**, except for
 * `accountsForAll`. Exact per-reason counts would pin this suite to one
 * capture's contents and turn any fixture refresh into a wall of false
 * failures; the floors pin the *behaviour* each scenario exists to prove.
 * `accountsForAll` is the exception because it is the one genuinely exact
 * property and the most valuable single assertion here: every record fed
 * lands in exactly one counted bucket, which is what catches a record
 * silently ceasing to be processed - the failure class that hurt the POC
 * twice (environment-simulation.md §3.3).
 */
export interface ScenarioExpectation {
  /**
   * Every fed record must land in exactly one counted bucket (forwarded +
   * skipped + rejected). Default true. The denominator is taken from the
   * feeder's own "Fed N record(s)" line rather than a constant here:
   * `--drop` makes the count depend on the capture's contents, and a
   * hardcoded number would silently become wrong the day a fixture changes.
   */
  accountsForAll?: boolean;
  /** Minimum `mla_skipped_total{reason}` deltas. */
  minSkipped?: Record<string, number>;
  /** Minimum `mla_rejected_total{reason}` deltas. */
  minRejected?: Record<string, number>;
  /** Minimum `mla_alerts_total{type}` deltas. */
  minAlerts?: Record<string, number>;
  /** Minimum `mla_ppa_delivery_outcomes_total{outcome}` deltas. */
  minOutcomes?: Record<string, number>;
  /** Minimum envelopes ppa-stub must hold at the end of the scenario. */
  minDelivered?: number;
}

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
  /** The pass condition. Absent means the scenario is orchestrated by `run-all.ts` with its own bespoke assertion (the infra three). */
  expect?: ScenarioExpectation;
  /** Fault to clear after the scenario, so a parked record can recover and the next scenario starts clean. `stub-fault` only. */
  clearFaultAfterFeed?: boolean;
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
    expect: {},
  },
  {
    name: 'partition-split',
    category: 'feeder',
    description:
      'The settlement leg forced onto a delayed partition, deterministically reproducing the real out-of-order arrival seen in 04_ZMW_to_EGP_partition_split.',
    exercises: 'Out-of-order cross-partition arrival (core-knowledge.md §2.6; US-MLA-01 ordering assumptions).',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SPLIT, '--delay-partition', '10=3000ms'],
    expect: {},
  },
  {
    name: 'transfer-rejection',
    category: 'feeder',
    description: 'The two curated prepareTransfer + StsRsnInf records - a real rejection, not a duplicate.',
    exercises: 'The D1 payload shape-check for prepareTransfer.',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_TRANSFER_REJ],
    expect: {},
  },
  {
    name: 'fxquote-rejection',
    category: 'feeder',
    description: 'All 19 curated FX-quote rejection records (no operation tag, StsRsnInf present).',
    exercises: 'The FX-quote rejection detection default from rejected-events.md §6 Q1.',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_FXQ_REJ],
    expect: { minSkipped: { 'fx-quote-rejected': 19 } },
  },
  {
    name: 'duplicate-record',
    category: 'feeder',
    description: 'Partition-2 slice with record index 10 (putQuotesByID/start) re-emitted immediately after itself.',
    exercises: 'At-least-once delivery / idempotent handling (US-MLA-07; engineering-rules.md §10.2).',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SLICE, '--duplicate', '10'],
    expect: {},
  },
  {
    name: 'dropped-record',
    category: 'feeder',
    description: 'Partition-2 slice with every putQuotesByID record omitted.',
    exercises: 'The missing-event path - a leg that never arrives.',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SLICE, '--drop', 'putQuotesByID'],
    expect: {},
  },
  {
    name: 'corrupt-record',
    category: 'feeder',
    description: 'Partition-2 slice with record index 0 replaced by malformed JSON.',
    exercises: 'The unreadable-record path: log, alert, advance the offset, never retried (plan.md §5).',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SLICE, '--corrupt', '0'],
    expect: { minSkipped: { unreadable: 1 } },
  },
  {
    name: 'missing-signature',
    category: 'feeder',
    description: 'Partition-2 slice with record index 15 (prepareTransfer/start) stripped of fspiop-signature.',
    exercises: 'The US-MLA-05 missing/invalid-signature security-alert path.',
    runnableNow: true,
    feederArgs: ['--file', FIXTURE_SLICE, '--strip-signature', '15'],
    expect: { minRejected: { 'missing-signature': 1 }, minAlerts: { signature: 1 } },
  },
  {
    name: 'ppa-503',
    category: 'stub-fault',
    description: 'ppa-stub returns 503 on every business-endpoint call.',
    exercises: 'Back-pressure: offset does not advance, redelivery on recovery (plan.md §8).',
    runnableNow: true,
    stubControl: { mode: '503' },
    expect: { minOutcomes: { 'server-error': 1 } },
    clearFaultAfterFeed: true,
    feederArgs: ['--file', FIXTURE_01, '--resign', '0-19'],
  },
  {
    name: 'ppa-4xx',
    category: 'stub-fault',
    description: 'ppa-stub returns 400 on every business-endpoint call.',
    exercises: 'Permanent failure: log full envelope, alert, advance - never retried (plan.md §8).',
    runnableNow: true,
    stubControl: { mode: '4xx' },
    expect: { minOutcomes: { 'client-error': 1 }, minAlerts: { rejection: 1 } },
    clearFaultAfterFeed: true,
    feederArgs: ['--file', FIXTURE_01, '--resign', '0-19'],
  },
  {
    name: 'ppa-timeout',
    category: 'stub-fault',
    description: 'ppa-stub never responds to a business-endpoint call.',
    exercises: 'Per-call timeout, configured independently of the retry budget (plan.md §8).',
    runnableNow: true,
    stubControl: { mode: 'timeout' },
    expect: { minOutcomes: { timeout: 1 } },
    clearFaultAfterFeed: true,
    feederArgs: ['--file', FIXTURE_01, '--resign', '0-19'],
  },
  {
    name: 'ppa-flaky',
    category: 'stub-fault',
    description: 'ppa-stub fails roughly half of business-endpoint calls with 500.',
    exercises: 'Retry with genuinely random jitter; retry-exhaustion accumulation toward the breaker threshold N (plan.md §8).',
    runnableNow: true,
    stubControl: { mode: 'flaky' },
    expect: { minOutcomes: { 'server-error': 1 } },
    clearFaultAfterFeed: true,
    feederArgs: ['--file', FIXTURE_01, '--resign', '0-19'],
  },
  {
    name: 'broker-restart',
    category: 'infra',
    description: 'Restart the Redpanda container mid-feed.',
    exercises:
      'Restart-without-loss and offset-resume-on-restart (US-MLA-01/07) - unprovable at all under the POC demo:replay tool (environment-simulation.md §2).',
    runnableNow: true,
    note: [
      'Ran live end to end and passed [2026-09-09, Phase 7 item #5]. The clause this note previously deferred - "full proof',
      'of MLA offset-resume behaviour needs the real consumer" - is now discharged: the real consumer exists and was read',
      'against this restart.',
      '',
      'Procedure, as actually run: feed the 500-record export at 25 TPS and `docker restart cch-mla-redpanda` at t=8s.',
      '',
      'Result: the producer reconnected and finished all 500; MLA reconnected on its own (health returned kafka=UP with no',
      'intervention); and the count MLA accounted for over the run equalled the topic end-offset delta exactly - 500',
      'produced, 500 accounted for, nothing lost across the restart.',
      '',
      'Measure loss against the BROKER, not the feeder: compare the consumer-group LOG-END-OFFSET delta against the sum of',
      'the MLA forwarded/skipped/rejected counters. That distinguishes "the feeder failed to produce" from "MLA lost a',
      'record", which a feeder-side count alone cannot. Note HIGH-WATERMARK is column 6 of `rpk topic describe -p`;',
      'column 5 is LOG-START-OFFSET and summing it silently yields near-zero.',
    ].join('\n'),
  },
  {
    name: 'mla-restart',
    category: 'infra',
    description: 'SIGKILL the MLA process mid-dispatch and restart it.',
    exercises: 'No loss, no duplication, resume from the committed offset (plan.md §5 exit criterion).',
    runnableNow: true,
    note: [
      'Ran live and passed [2026-09-09, Phase 7 item #5]. The stated blocker - "needs the real MLA consumer and',
      'offset-commit logic" - was satisfied when Phase 2 closed; the flag was stale, not a real dependency.',
      '',
      'Procedure, as actually run: reset ppa-stub, feed the 500-record export ONCE at 25 TPS, SIGKILL the MLA at t=8s,',
      'restart it, then wait for broker-side TOTAL-LAG to reach 0 and compare received.jsonl against a single-instance',
      'baseline on the `id` + `msgType` key.',
      '',
      'Result: 28 of 116 envelopes had been delivered at the moment of the kill; after restart all 116 arrived, with no',
      'gaps - genuine resume-from-committed-offset, not merely a clean re-run. Zero duplicates were observed, but that is',
      'NOT a guarantee and must not be read as exactly-once: MLA is at-least-once by design (N1 - the offset advances only',
      'on a PPA 200), so a redelivery after an ungraceful kill is correct behaviour. This kill simply landed outside the',
      'window between delivery and offset commit.',
      '',
      '**Identify the MLA process by the port it owns, never by a pattern match on `build/index.js`.** This box runs ~41',
      'unrelated `build/index.js` processes from the Tazama stack, and `pgrep -f build/index.js | head -1` selects one of',
      'those, not the MLA. Use: ss -lptnH "sport = :3001", or filter candidates by /proc/<pid>/cwd.',
    ].join('\n'),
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
