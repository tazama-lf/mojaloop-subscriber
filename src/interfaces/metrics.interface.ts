// SPDX-License-Identifier: Apache-2.0

/**
 * The metrics port (Phase 6, `plan.md` §9; `engineering-rules.md` §9's
 * observability question list; US-MON-01).
 *
 * **Named methods, not a generic `increment(name, labels)` dispatch** -
 * the same shape `Logger` (`logger.interface.ts`) already established in
 * this codebase for the same reason: a generic name-string surface only
 * moves the stringly-typed risk from the adapter into every call site,
 * with no compile-time guarantee a caller spelled a metric's name or its
 * label set correctly. Each method here corresponds to exactly one metric
 * this codebase actually emits; the adapter (`clients/metrics.client.ts`)
 * is the only place a `prom-client` metric name is spelled out.
 *
 * **What each method answers, mapped to `core-knowledge.md` §9's six
 * operator questions and US-MON-01's own acceptance criteria:**
 *
 * - Is the pipeline moving? `incrementForwarded`, `setConsumerLag`.
 * - Is anything being dropped, deliberately? `incrementSkip`,
 *   `incrementRejection` — one counter per named reason, no exceptions
 *   (`engineering-rules.md` §9: "a metric for every decision the code
 *   makes silently").
 * - Are we degrading? `incrementTokenizationFailure`.
 * - Are we backed up? `incrementDeliveryOutcome`, `setPiiBreakerState`,
 *   `setPpaBreakerState`, `setPartitionPaused`.
 * - Is anything stuck? `setPartitionPaused` (this codebase's own reading
 *   of US-MON-01's "paused-offset-rate" — see the adapter's own comment
 *   on why a 0/1 paused gauge, not a literal rate, is what is built here;
 *   flagged as an interpretation of an underspecified term, not a guess
 *   silently buried).
 * - Are we within budget? `observeAckLatencyMs` against the 200ms p95
 *   budget (US-PERF-01).
 */
export interface Metrics {
  /** Phase 2's own five skip reasons (`unreadable`, `fx-quote-rejected`, `egress`, `party-lookup`, `unclassifiable`) - structural, never alerted (`engineering-rules.md` §9). */
  incrementSkip: (reason: string) => void;
  /** Phase 3/4's own permanent-rejection reasons (`missing-signature`, `invalid-signature`, `key-source-unavailable`, `incomplete-envelope`, `invalid-envelope-schema`) plus a PPA 4xx (`client-error`). */
  incrementRejection: (reason: string) => void;
  /** One occurrence per `pii-secret-unavailable` result, whether it resolves on retry, parks, or is still parked - a count of *attempts* that hit an unavailable secret, not only terminal failures. */
  incrementTokenizationFailure: () => void;
  /** A schema-valid envelope actually forwarded to PPA and durably delivered (HTTP 200) - the pipeline's own throughput signal. */
  incrementForwarded: (eventType: string) => void;
  /** Every `PpaClient.deliver` call's own outcome (`PpaDeliveryResult`'s six-way union) - one increment per HTTP round trip, including retries, not one per record. */
  incrementDeliveryOutcome: (outcome: string) => void;
  /** The PII secret's own process-wide breaker (`circuit-breaker.service.ts`) - one gauge, no labels, `true` while tripped. */
  setPiiBreakerState: (open: boolean) => void;
  /** PPA's own per-partition breaker (`ppa-circuit-breaker.service.ts`) - a genuinely different shape from the PII gauge above, one series per partition, not a single flattened boolean (`plan.md` §9's own trap about this). */
  setPpaBreakerState: (partition: number, open: boolean) => void;
  /** Current pause state of one partition (`KafkaClient.pause`/`resume`'s own single source of truth for this gauge). */
  setPartitionPaused: (partition: number, paused: boolean) => void;
  /** Broker high-water-mark minus this consumer's own last-processed offset, per partition - real lag, not a proxy. */
  setConsumerLag: (partition: number, lag: number) => void;
  /** Milliseconds from Kafka consume to PPA HTTP 200 (US-PERF-01) - observed only on a `success` delivery outcome, the AC's own literal definition; a record that never reaches PPA has nothing to observe here. */
  observeAckLatencyMs: (ms: number) => void;
  /** Phase 6's fourth checklist item (`plan.md` §9): one occurrence per `Alert` port call (`alert.interface.ts`), by `type` (`signature`/`rejection`/`retry-exhaustion`/`breaker-trip`/`tokenization-failure`) and `severity` (`informational`/`failure`) - the metrics-based alert path a Prometheus/Alertmanager stack rules against directly, independent of whether a webhook sink is also configured (`clients/alert.client.ts`). Typed as plain strings, not `AlertSeverity`, deliberately - `Metrics` stays uncoupled from `Alert`'s own type, the same "one level of abstraction" discipline `incrementSkip`/`incrementRejection` already apply to their own string reasons. */
  incrementAlert: (type: string, severity: string) => void;
  /** The current snapshot, rendered in Prometheus text exposition format - what the `/metrics` HTTP route serves verbatim. */
  render: () => Promise<string>;
}
