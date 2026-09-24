// SPDX-License-Identifier: Apache-2.0

/** Named methods, not a generic `increment(name, labels)` dispatch - `clients/metrics.client.ts` is the only place a `prom-client` metric name is spelled out. */
export interface Metrics {
  /** Phase 2's own five skip reasons - structural, never alerted. */
  incrementSkip: (reason: string) => void;
  /** Permanent-rejection reasons plus a PPA 4xx (`client-error`). */
  incrementRejection: (reason: string) => void;
  /** One occurrence per `pii-secret-unavailable` result - a count of attempts, not only terminal failures. */
  incrementTokenizationFailure: () => void;
  /** A schema-valid envelope actually forwarded to PPA and durably delivered (HTTP 200) - the pipeline's own throughput signal. */
  incrementForwarded: (eventType: string) => void;
  /** Every `PpaClient.deliver` call's own outcome - one increment per HTTP round trip, including retries, not one per record. */
  incrementDeliveryOutcome: (outcome: string) => void;
  /** The PII secret's own process-wide breaker - one gauge, no labels, `true` while tripped. */
  setPiiBreakerState: (open: boolean) => void;
  /** Whether PPA_MTLS_DISABLED is active - set once at boot from config, so a scraped 1 is visible in an environment that should never run with delivery mTLS bypassed. */
  setPpaMtlsBypassed: (bypassed: boolean) => void;
  /** PPA's own per-partition breaker - one series per partition, not a single flattened boolean. */
  setPpaBreakerState: (partition: number, open: boolean) => void;
  /** Current pause state of one partition. */
  setPartitionPaused: (partition: number, paused: boolean) => void;
  /** How long a partition has been parked, in seconds - a growing number, not a flat 1 the way `setPartitionPaused` alone reads. */
  setParkAgeSeconds: (partition: number, seconds: number) => void;
  /** Removes the park-age series once a partition resumes - a park that no longer exists should not linger in `/metrics`. */
  clearParkAgeSeconds: (partition: number) => void;
  /** Broker high-water-mark minus this consumer's own last-processed offset, per partition - real lag, not a proxy. */
  setConsumerLag: (partition: number, lag: number) => void;
  /** Milliseconds from Kafka consume to PPA HTTP 200 - observed only on a `success` delivery outcome. */
  observeAckLatencyMs: (ms: number) => void;
  /** One occurrence per `Alert` port call, by `type` and `severity` - the metrics-based alert path a Prometheus/Alertmanager stack rules against directly. */
  incrementAlert: (type: string, severity: string) => void;
  /** A webhook POST that was not sent - the in-flight cap was already full. The metrics-based sink above is unaffected; this only tracks loss on the secondary, best-effort webhook path. */
  incrementAlertDropped: (type: string) => void;
  /** The current snapshot, rendered in Prometheus text exposition format. */
  render: () => Promise<string>;
}
