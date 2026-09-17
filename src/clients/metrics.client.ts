// SPDX-License-Identifier: Apache-2.0
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';
import type { Metrics } from '../interfaces/metrics.interface';

/**
 * The only module in this codebase that imports `prom-client`
 */
const ACK_LATENCY_BUCKETS_MS = [10, 25, 50, 75, 100, 150, 200, 300, 500, 1000, 2000, 5000, 10000, 30000];

const METRIC_PREFIX = 'mla_';

export class PromClientMetrics implements Metrics {
  private readonly registry: Registry;
  private readonly skipped: Counter<'reason'>;
  private readonly rejected: Counter<'reason'>;
  private readonly tokenizationFailures: Counter;
  private readonly keyStoreUnavailable: Counter;
  private readonly forwarded: Counter<'event_type'>;
  private readonly deliveryOutcomes: Counter<'outcome'>;
  private readonly piiBreakerState: Gauge;
  private readonly jwsBreakerState: Gauge;
  private readonly jwsValidationBypassed: Gauge;
  private readonly ppaMtlsBypassed: Gauge;
  private readonly ppaBreakerState: Gauge<'partition'>;
  private readonly partitionPaused: Gauge<'partition'>;
  private readonly parkAgeSeconds: Gauge<'partition'>;
  private readonly consumerLag: Gauge<'partition'>;
  private readonly ackLatencyMs: Histogram;
  private readonly alerts: Counter<'type' | 'severity'>;

  constructor(functionName: string) {
    this.registry = new Registry();
    this.registry.setDefaultLabels({ service: functionName });
    // Standard process/event-loop metrics (CPU, RSS, event-loop lag) -
    // useful on any Prometheus-scraped Node service
    collectDefaultMetrics({ register: this.registry, prefix: METRIC_PREFIX });

    this.skipped = new Counter({
      name: `${METRIC_PREFIX}skipped_total`,
      help: 'Records skipped for a structural reason (unreadable, fx-quote-rejected, egress, party-lookup, unclassifiable) - never alerted.',
      labelNames: ['reason'],
      registers: [this.registry],
    });
    this.rejected = new Counter({
      name: `${METRIC_PREFIX}rejected_total`,
      help: 'Records permanently rejected (missing/invalid signature, incomplete/invalid envelope, PPA client-error) - alerted. A key-source outage is transient, not counted here (qa-review-findings.md F-01) - see mla_keystore_unavailable_total.',
      labelNames: ['reason'],
      registers: [this.registry],
    });
    this.tokenizationFailures = new Counter({
      name: `${METRIC_PREFIX}tokenization_failures_total`,
      help: 'Occurrences of a pii-secret-unavailable result - one per attempt, including retries, not only terminal failures.',
      registers: [this.registry],
    });
    this.keyStoreUnavailable = new Counter({
      name: `${METRIC_PREFIX}keystore_unavailable_total`,
      help: 'Occurrences of a key-source-unavailable result - one per attempt, including retries, not only terminal failures (qa-review-findings.md F-01).',
      registers: [this.registry],
    });
    this.forwarded = new Counter({
      name: `${METRIC_PREFIX}forwarded_total`,
      help: 'Envelopes forwarded to PPA and durably delivered (HTTP 200), by eventType.',
      labelNames: ['event_type'],
      registers: [this.registry],
    });
    this.deliveryOutcomes = new Counter({
      name: `${METRIC_PREFIX}ppa_delivery_outcomes_total`,
      help: 'Every PpaClient.deliver call outcome (success/client-error/server-error/timeout/tls-handshake-failure/network-error) - one per HTTP round trip, including retries.',
      labelNames: ['outcome'],
      registers: [this.registry],
    });
    this.piiBreakerState = new Gauge({
      name: `${METRIC_PREFIX}pii_breaker_state`,
      help: 'The PII secret process-wide circuit breaker: 1 while tripped, 0 otherwise. No labels - deliberately one series, unlike the per-partition PPA breaker below (see circuit-breaker.service.ts).',
      registers: [this.registry],
    });
    this.jwsBreakerState = new Gauge({
      name: `${METRIC_PREFIX}jws_breaker_state`,
      help: 'The DFSP public-key store process-wide circuit breaker: 1 while tripped, 0 otherwise (qa-review-findings.md F-01) - same shape as mla_pii_breaker_state, a genuinely independent domain.',
      registers: [this.registry],
    });
    this.jwsValidationBypassed = new Gauge({
      name: `${METRIC_PREFIX}jws_validation_bypassed`,
      help: 'Whether JWS signature verification is disabled by JWS_VALIDATION_DISABLED: 1 while bypassed, 0 (the required default) otherwise. Set once at boot - a scoped, reversible testing-only escape hatch, never production-safe.',
      registers: [this.registry],
    });
    this.ppaMtlsBypassed = new Gauge({
      name: `${METRIC_PREFIX}ppa_mtls_bypassed`,
      help: 'Whether PPA delivery mTLS is disabled by PPA_MTLS_DISABLED: 1 while bypassed (plain HTTP, no client certificate), 0 (the required default) otherwise. Set once at boot - a scoped, reversible testing-only escape hatch, never production-safe.',
      registers: [this.registry],
    });
    this.ppaBreakerState = new Gauge({
      name: `${METRIC_PREFIX}ppa_breaker_state`,
      help: 'PPA per-partition circuit breaker: 1 while a given partition breaker is tripped, 0 otherwise. One series per partition, deliberately not flattened to a single gauge (see ppa-circuit-breaker.service.ts).',
      labelNames: ['partition'],
      registers: [this.registry],
    });
    this.partitionPaused = new Gauge({
      name: `${METRIC_PREFIX}partition_paused`,
      help: 'This codebase reading of US-MON-01 paused-offset-rate: 1 while a partition is paused (consumption withheld pending retry/reprobe), 0 otherwise - a state gauge, not a literal rate, since the source acceptance criterion does not define one.',
      labelNames: ['partition'],
      registers: [this.registry],
    });
    this.parkAgeSeconds = new Gauge({
      name: `${METRIC_PREFIX}park_age_seconds`,
      help: 'How long a partition has been parked (offset withheld, pending JWS/PII/PPA recovery), in seconds - removed once it resumes (qa-review-findings.md F-10).',
      labelNames: ['partition'],
      registers: [this.registry],
    });
    this.consumerLag = new Gauge({
      name: `${METRIC_PREFIX}consumer_lag`,
      help: 'Consumer lag per partition: the broker high-water mark minus the last offset this instance has processed.',
      labelNames: ['partition'],
      registers: [this.registry],
    });
    this.ackLatencyMs = new Histogram({
      name: `${METRIC_PREFIX}ack_latency_ms`,
      help: 'Milliseconds from Kafka consume to PPA HTTP 200 (US-PERF-01, 200ms p95 budget) - observed only on a successful delivery.',
      buckets: ACK_LATENCY_BUCKETS_MS,
      registers: [this.registry],
    });
    this.alerts = new Counter({
      name: `${METRIC_PREFIX}alerts_total`,
      help: 'Phase 6 alert paths raised (Alert port, alert.interface.ts), by type and severity - the metrics-based sink a Prometheus/Alertmanager stack rules against directly (R-37, alert routing itself, is still open with CCH).',
      labelNames: ['type', 'severity'],
      registers: [this.registry],
    });
  }

  incrementSkip(reason: string): void {
    this.skipped.inc({ reason });
  }

  incrementRejection(reason: string): void {
    this.rejected.inc({ reason });
  }

  incrementTokenizationFailure(): void {
    this.tokenizationFailures.inc();
  }

  incrementKeyStoreUnavailable(): void {
    this.keyStoreUnavailable.inc();
  }

  incrementForwarded(eventType: string): void {
    this.forwarded.inc({ event_type: eventType });
  }

  incrementDeliveryOutcome(outcome: string): void {
    this.deliveryOutcomes.inc({ outcome });
  }

  setPiiBreakerState(open: boolean): void {
    this.piiBreakerState.set(open ? 1 : 0);
  }

  setJwsBreakerState(open: boolean): void {
    this.jwsBreakerState.set(open ? 1 : 0);
  }

  setJwsValidationBypassed(bypassed: boolean): void {
    this.jwsValidationBypassed.set(bypassed ? 1 : 0);
  }

  setPpaMtlsBypassed(bypassed: boolean): void {
    this.ppaMtlsBypassed.set(bypassed ? 1 : 0);
  }

  setPpaBreakerState(partition: number, open: boolean): void {
    this.ppaBreakerState.set({ partition: String(partition) }, open ? 1 : 0);
  }

  setPartitionPaused(partition: number, paused: boolean): void {
    this.partitionPaused.set({ partition: String(partition) }, paused ? 1 : 0);
  }

  setParkAgeSeconds(partition: number, seconds: number): void {
    this.parkAgeSeconds.set({ partition: String(partition) }, seconds);
  }

  clearParkAgeSeconds(partition: number): void {
    this.parkAgeSeconds.remove({ partition: String(partition) });
  }

  setConsumerLag(partition: number, lag: number): void {
    this.consumerLag.set({ partition: String(partition) }, lag);
  }

  observeAckLatencyMs(ms: number): void {
    this.ackLatencyMs.observe(ms);
  }

  incrementAlert(type: string, severity: string): void {
    this.alerts.inc({ type, severity });
  }

  async render(): Promise<string> {
    return await this.registry.metrics();
  }
}
