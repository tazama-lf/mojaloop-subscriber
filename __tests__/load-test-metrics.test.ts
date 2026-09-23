// SPDX-License-Identifier: Apache-2.0
import { parseSnapshot, deltaBuckets, meetsBudget } from '../tools/load-test/metrics-snapshot';

/**
 * `tools/load-test/metrics-snapshot.ts` decides whether US-PERF-01's 200ms
 * p95 budget was met, so it is the one piece of Phase 7's tooling whose own
 * correctness the load-test result rests on entirely. A verification
 * instrument that cannot be shown to fail proves nothing when it passes
 * (`engineering-rules.md` §11) - and a *breaching* run cannot be staged to
 * order against a real broker, which is exactly why the breach cases below
 * are asserted here rather than only live.
 *
 * These cover `tools/`, which sits outside `collectCoverageFrom`
 * (`jest.config.ts` scopes coverage to `src/**`), so they add no coverage
 * percentage - they are here for correctness, not for the gate.
 */

const buckets = (pairs: [number, number][]): { le: number; cumulativeCount: number }[] =>
  pairs.map(([le, cumulativeCount]) => ({ le, cumulativeCount }));

const withInf = (pairs: [number, number][], total: number): { le: number; cumulativeCount: number }[] => [
  ...buckets(pairs),
  { le: Number.POSITIVE_INFINITY, cumulativeCount: total },
];

describe('meetsBudget', () => {
  it('passes when at least 95% of samples are at or under the budget bucket', () => {
    const verdict = meetsBudget(withInf([[200, 95]], 100), 200);
    expect(verdict).toMatchObject({ samples: 100, withinBudget: 95, measuredAtMs: 200, meets: true });
    expect(verdict.fraction).toBeCloseTo(0.95);
  });

  it('fails at exactly one sample below the threshold - the boundary the budget turns on', () => {
    const verdict = meetsBudget(withInf([[200, 94]], 100), 200);
    expect(verdict.meets).toBe(false);
    expect(verdict.fraction).toBeCloseTo(0.94);
  });

  it('fails a genuinely breaching run', () => {
    // 60% inside 200ms, a long tail beyond it - the shape a real p95 breach has.
    const verdict = meetsBudget(
      withInf(
        [
          [200, 600],
          [1000, 900],
        ],
        1000,
      ),
      200,
    );
    expect(verdict.meets).toBe(false);
    expect(verdict.withinBudget).toBe(600);
  });

  it('measures at the tightest bucket at or below the budget, never a coarser one', () => {
    // No boundary on 250, so the honest answer is the 200 bucket, not the 300 one.
    const verdict = meetsBudget(
      withInf(
        [
          [200, 96],
          [300, 99],
        ],
        100,
      ),
      250,
    );
    expect(verdict.measuredAtMs).toBe(200);
    expect(verdict.meets).toBe(true);
  });

  it('refuses a verdict when no bucket boundary sits at or below the budget', () => {
    // Rather than silently approximating against the 10ms bucket.
    const verdict = meetsBudget(withInf([[10, 100]], 100), 5);
    expect(verdict.meets).toBe(false);
    expect(verdict.samples).toBe(100);
  });

  it('refuses a verdict on an empty histogram rather than dividing by zero', () => {
    const verdict = meetsBudget(withInf([[200, 0]], 0), 200);
    expect(verdict).toMatchObject({ samples: 0, fraction: 0, meets: false });
  });
});

describe('deltaBuckets', () => {
  it('subtracts a prior snapshot so a run is read in isolation from earlier traffic', () => {
    const before = withInf([[200, 40]], 50);
    const after = withInf([[200, 140]], 150);
    expect(meetsBudget(deltaBuckets(before, after), 200)).toMatchObject({
      samples: 100,
      withinBudget: 100,
      meets: true,
    });
  });

  it('treats a bucket absent from the baseline as zero rather than dropping it', () => {
    expect(deltaBuckets([], withInf([[200, 7]], 9))).toEqual(withInf([[200, 7]], 9));
  });
});

describe('parseSnapshot', () => {
  const text = [
    'mla_forwarded_total{event_type="QUOTE",service="cch-mla"} 23',
    'mla_forwarded_total{event_type="TRANSFER",service="cch-mla"} 32',
    'mla_ppa_delivery_outcomes_total{outcome="success",service="cch-mla"} 136',
    'mla_ppa_delivery_outcomes_total{outcome="transient",service="cch-mla"} 4',
    'mla_skipped_total{reason="egress",service="cch-mla"} 571',
    'mla_rejected_total{reason="incomplete-envelope",service="cch-mla"} 144',
    'mla_ack_latency_ms_bucket{le="10",service="cch-mla"} 135',
    'mla_ack_latency_ms_bucket{le="200",service="cch-mla"} 136',
    'mla_ack_latency_ms_bucket{le="+Inf",service="cch-mla"} 136',
    'mla_ack_latency_ms_sum{service="cch-mla"} 444',
    'mla_ack_latency_ms_count{service="cch-mla"} 136',
    'mla_consumer_lag{partition="0",service="cch-mla"} 3',
    'mla_consumer_lag{partition="1",service="cch-mla"} 0',
  ].join('\n');

  it('sums a labelled counter family across its label values', () => {
    expect(parseSnapshot(text).forwardedTotal).toBe(55);
  });

  it('keeps delivery outcomes separate by outcome, so a failure is never folded into success', () => {
    expect(parseSnapshot(text).deliveryOutcomes).toEqual({ success: 136, transient: 4 });
  });

  it('parses +Inf as the histogram total rather than as NaN', () => {
    const inf = parseSnapshot(text).ackLatencyBuckets.at(-1);
    expect(inf?.le).toBe(Number.POSITIVE_INFINITY);
    expect(inf?.cumulativeCount).toBe(136);
  });

  it('keeps consumer lag per partition, since one lagging partition must not be averaged away', () => {
    expect(parseSnapshot(text).lagByPartition).toEqual({ '0': 3, '1': 0 });
  });

  it('does not confuse mla_ack_latency_ms_count with the _bucket family', () => {
    const snapshot = parseSnapshot(text);
    expect(snapshot.ackLatencyCount).toBe(136);
    expect(snapshot.ackLatencySum).toBe(444);
  });
});
