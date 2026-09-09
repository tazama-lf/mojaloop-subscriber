// SPDX-License-Identifier: Apache-2.0

/**
 * Reads and interprets MLA's own `/metrics` endpoint for the load test
 * (`plan.md` §10's third Phase 7 item; US-PERF-01).
 *
 * **This module measures; it never generates load.** `capture-feeder`'s
 * `--tps` drives the feed, MLA's own Phase 6 instrumentation records what
 * happened, and this reads that record back. Nothing here re-implements a
 * clock: `mla_ack_latency_ms` was built and live-verified in Phase 6
 * (`plan.md` §9) and is the authority on ack latency - a second, tool-side
 * stopwatch would measure the harness rather than the service, and the two
 * would eventually disagree with no way to say which was right.
 */

/** One histogram bucket, cumulative as Prometheus defines it (`le` = "less than or equal"). */
export interface Bucket {
  le: number;
  cumulativeCount: number;
}

export interface Snapshot {
  /** Wall-clock ms when this snapshot was taken - the basis for achieved-TPS between two snapshots. */
  at: number;
  forwardedTotal: number;
  deliveryOutcomes: Record<string, number>;
  skippedTotal: number;
  rejectedTotal: number;
  ackLatencyCount: number;
  ackLatencySum: number;
  ackLatencyBuckets: Bucket[];
  /** Per-partition consumer lag, keyed by partition. */
  lagByPartition: Record<string, number>;
  alertsTotal: number;
}

/** Sums every sample of one metric family, ignoring labels. */
export function sumFamily(text: string, metric: string): number {
  const pattern = new RegExp(`^${metric}(?:\\{[^}]*\\})?\\s+(\\S+)$`, 'gm');
  let total = 0;
  for (const match of text.matchAll(pattern)) {
    const value = Number(match[1]);
    if (Number.isFinite(value)) total += value;
  }
  return total;
}

/** Sums one metric family grouped by a single label's value - e.g. `outcome` on the delivery counter. Exported so the scenario runner asserts per-reason deltas against the same parser this module already uses, rather than a second, divergent one. */
export function sumByLabel(text: string, metric: string, label: string): Record<string, number> {
  const pattern = new RegExp(`^${metric}\\{([^}]*)\\}\\s+(\\S+)$`, 'gm');
  const result: Record<string, number> = {};
  for (const match of text.matchAll(pattern)) {
    const labels = match[1] ?? '';
    const value = Number(match[2]);
    const labelMatch = new RegExp(`${label}="([^"]*)"`).exec(labels);
    if (labelMatch?.[1] === undefined || !Number.isFinite(value)) continue;
    result[labelMatch[1]] = (result[labelMatch[1]] ?? 0) + value;
  }
  return result;
}

function parseBuckets(text: string, metric: string): Bucket[] {
  const pattern = new RegExp(`^${metric}_bucket\\{([^}]*)\\}\\s+(\\S+)$`, 'gm');
  const buckets: Bucket[] = [];
  for (const match of text.matchAll(pattern)) {
    const leMatch = /le="([^"]*)"/.exec(match[1] ?? '');
    const raw = leMatch?.[1];
    if (raw === undefined) continue;
    const le = raw === '+Inf' ? Number.POSITIVE_INFINITY : Number(raw);
    const cumulativeCount = Number(match[2]);
    if (Number.isFinite(cumulativeCount)) buckets.push({ le, cumulativeCount });
  }
  return buckets.sort((a, b) => a.le - b.le);
}

export function parseSnapshot(text: string, at: number = Date.now()): Snapshot {
  return {
    at,
    forwardedTotal: sumFamily(text, 'mla_forwarded_total'),
    deliveryOutcomes: sumByLabel(text, 'mla_ppa_delivery_outcomes_total', 'outcome'),
    skippedTotal: sumFamily(text, 'mla_skipped_total'),
    rejectedTotal: sumFamily(text, 'mla_rejected_total'),
    ackLatencyCount: sumFamily(text, 'mla_ack_latency_ms_count'),
    ackLatencySum: sumFamily(text, 'mla_ack_latency_ms_sum'),
    ackLatencyBuckets: parseBuckets(text, 'mla_ack_latency_ms'),
    lagByPartition: sumByLabel(text, 'mla_consumer_lag', 'partition'),
    alertsTotal: sumFamily(text, 'mla_alerts_total'),
  };
}

/** Bucket-wise `after - before`, so a run's own latencies are read in isolation from anything the process did earlier. */
export function deltaBuckets(before: Bucket[], after: Bucket[]): Bucket[] {
  const beforeByLe = new Map(before.map((b) => [b.le, b.cumulativeCount]));
  return after.map((b) => ({ le: b.le, cumulativeCount: b.cumulativeCount - (beforeByLe.get(b.le) ?? 0) }));
}

export interface BudgetVerdict {
  /** Samples observed in the window. A verdict on too few samples is not evidence, so callers must check this. */
  samples: number;
  /** Samples at or under the budget. */
  withinBudget: number;
  fraction: number;
  /** The tightest bucket boundary that is <= the budget - the value the fraction is actually computed at. */
  measuredAtMs: number;
  meets: boolean;
}

/**
 * **An exact statement, not an interpolated estimate.** The usual way to
 * read a p95 out of a Prometheus histogram (`histogram_quantile`) linearly
 * interpolates *within* the bucket the quantile falls in, which invents
 * precision the histogram does not carry. That is unnecessary here:
 * `ACK_LATENCY_BUCKETS_MS` (metrics.client.ts) places a boundary exactly on
 * 200, US-PERF-01's own budget, so the question "is p95 <= 200ms" reduces to
 * the exact counting question "are at least 95% of samples in the le=200
 * bucket" - answerable from the raw counts with no interpolation at all.
 *
 * Returns `meets: false` when no bucket boundary sits at or below the
 * budget, rather than silently approximating against a coarser one.
 */
export function meetsBudget(buckets: Bucket[], budgetMs: number, quantile = 0.95): BudgetVerdict {
  const total = buckets.find((b) => b.le === Number.POSITIVE_INFINITY)?.cumulativeCount ?? 0;
  const candidates = buckets.filter((b) => b.le <= budgetMs);
  const bucket = candidates.at(-1);
  if (bucket === undefined || total === 0) {
    return { samples: total, withinBudget: 0, fraction: 0, measuredAtMs: budgetMs, meets: false };
  }
  const fraction = bucket.cumulativeCount / total;
  return {
    samples: total,
    withinBudget: bucket.cumulativeCount,
    fraction,
    measuredAtMs: bucket.le,
    meets: fraction >= quantile,
  };
}

export async function fetchSnapshot(metricsUrl: string): Promise<Snapshot> {
  const response = await fetch(metricsUrl);
  if (!response.ok) throw new Error(`GET ${metricsUrl} returned ${String(response.status)}`);
  return parseSnapshot(await response.text());
}
