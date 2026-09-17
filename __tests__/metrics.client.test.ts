// SPDX-License-Identifier: Apache-2.0
import { PromClientMetrics } from '../src/clients/metrics.client';

/**
 * The one file that actually exercises `prom-client` for real - every other
 * suite that needs a `Metrics` port uses a plain `jest.fn()` fake
 * (`logger.client.test.ts`'s own precedent for `Logger`/`pino`). This file's
 * job is proving the adapter's own mapping from `Metrics`'s named methods to
 * real, correctly-labelled `prom-client` series, and that `render()` produces
 * genuine Prometheus text exposition format - not that the pipeline calls
 * them correctly (`ingestion-consumer.service.test.ts`'s own job).
 */

const FUNCTION_NAME = 'cch-mla-test';

describe('PromClientMetrics', () => {
  it('renders in Prometheus text-exposition format, including the default process metrics', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    const snapshot = await metrics.render();

    expect(snapshot).toContain('# HELP');
    expect(snapshot).toContain('# TYPE');
    // collectDefaultMetrics, prefixed like every named metric below.
    expect(snapshot).toMatch(/mla_process_cpu_user_seconds_total/);
  });

  it('tags every series with the service name as a default label', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);
    metrics.incrementForwarded('QUOTE');

    const snapshot = await metrics.render();

    expect(snapshot).toMatch(/mla_forwarded_total\{[^}]*event_type="QUOTE"[^}]*\}\s+1/);
    expect(snapshot).toMatch(/mla_forwarded_total\{[^}]*service="cch-mla-test"[^}]*\}\s+1/);
  });

  it('increments mla_skipped_total by reason, independently per label', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.incrementSkip('egress');
    metrics.incrementSkip('egress');
    metrics.incrementSkip('party-lookup');

    const snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_skipped_total\{[^}]*reason="egress"[^}]*\}\s+2/);
    expect(snapshot).toMatch(/mla_skipped_total\{[^}]*reason="party-lookup"[^}]*\}\s+1/);
  });

  it('increments mla_rejected_total by reason', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.incrementRejection('missing-signature');

    const snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_rejected_total\{[^}]*reason="missing-signature"[^}]*\}\s+1/);
  });

  it('increments mla_tokenization_failures_total with no labels', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.incrementTokenizationFailure();
    metrics.incrementTokenizationFailure();

    const snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_tokenization_failures_total\{[^}]*\}\s+2/);
  });

  it('increments mla_keystore_unavailable_total with no labels (qa-review-findings.md F-01)', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.incrementKeyStoreUnavailable();
    metrics.incrementKeyStoreUnavailable();
    metrics.incrementKeyStoreUnavailable();

    const snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_keystore_unavailable_total\{[^}]*\}\s+3/);
  });

  it('increments mla_ppa_delivery_outcomes_total by outcome', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.incrementDeliveryOutcome('server-error');
    metrics.incrementDeliveryOutcome('success');

    const snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_ppa_delivery_outcomes_total\{[^}]*outcome="server-error"[^}]*\}\s+1/);
    expect(snapshot).toMatch(/mla_ppa_delivery_outcomes_total\{[^}]*outcome="success"[^}]*\}\s+1/);
  });

  it('sets mla_pii_breaker_state as a single, unlabelled 0/1 gauge', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.setPiiBreakerState(true);
    let snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_pii_breaker_state\{[^}]*\}\s+1/);

    metrics.setPiiBreakerState(false);
    snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_pii_breaker_state\{[^}]*\}\s+0/);
  });

  it('sets mla_jws_breaker_state as a single, unlabelled 0/1 gauge, independent of mla_pii_breaker_state (qa-review-findings.md F-01)', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.setJwsBreakerState(true);
    let snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_jws_breaker_state\{[^}]*\}\s+1/);
    expect(snapshot).toMatch(/mla_pii_breaker_state\{[^}]*\}\s+0/);

    metrics.setJwsBreakerState(false);
    snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_jws_breaker_state\{[^}]*\}\s+0/);
  });

  it('sets mla_jws_validation_bypassed as a single 0/1 gauge, defaulting to 0 until set', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    let snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_jws_validation_bypassed\{[^}]*\}\s+0/);

    metrics.setJwsValidationBypassed(true);
    snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_jws_validation_bypassed\{[^}]*\}\s+1/);
  });

  it('sets mla_ppa_mtls_bypassed as a single 0/1 gauge, defaulting to 0 until set - a genuinely independent bypass from mla_jws_validation_bypassed', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    let snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_ppa_mtls_bypassed\{[^}]*\}\s+0/);

    metrics.setPpaMtlsBypassed(true);
    snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_ppa_mtls_bypassed\{[^}]*\}\s+1/);
  });

  it('sets mla_ppa_breaker_state per partition - a genuinely different shape from the PII gauge above', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.setPpaBreakerState(2, true);
    metrics.setPpaBreakerState(5, false);

    const snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_ppa_breaker_state\{[^}]*partition="2"[^}]*\}\s+1/);
    expect(snapshot).toMatch(/mla_ppa_breaker_state\{[^}]*partition="5"[^}]*\}\s+0/);
  });

  it('sets mla_partition_paused per partition, toggling 1/0', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.setPartitionPaused(2, true);
    let snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_partition_paused\{[^}]*partition="2"[^}]*\}\s+1/);

    metrics.setPartitionPaused(2, false);
    snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_partition_paused\{[^}]*partition="2"[^}]*\}\s+0/);
  });

  it('sets mla_park_age_seconds per partition, and removes the series on clear (qa-review-findings.md F-10)', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.setParkAgeSeconds(2, 12.5);
    let snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_park_age_seconds\{[^}]*partition="2"[^}]*\}\s+12\.5/);

    metrics.clearParkAgeSeconds(2);
    snapshot = await metrics.render();
    expect(snapshot).not.toMatch(/mla_park_age_seconds\{[^}]*partition="2"[^}]*\}/);
  });

  it('sets mla_consumer_lag per partition', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.setConsumerLag(3, 42);

    const snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_consumer_lag\{[^}]*partition="3"[^}]*\}\s+42/);
  });

  it('observes mla_ack_latency_ms as a histogram, with a bucket at/around the 200ms budget', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.observeAckLatencyMs(150);

    const snapshot = await metrics.render();
    expect(snapshot).toContain('mla_ack_latency_ms_bucket');
    expect(snapshot).toMatch(/mla_ack_latency_ms_bucket\{[^}]*le="200"[^}]*\}\s+1/);
    expect(snapshot).toMatch(/mla_ack_latency_ms_sum\{[^}]*\}\s+150/);
  });

  it('increments mla_alerts_total by type and severity - Phase 6 checklist item 4 (plan.md §9)', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.incrementAlert('signature', 'failure');
    metrics.incrementAlert('retry-exhaustion', 'informational');

    const snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_alerts_total\{[^}]*type="signature"[^}]*severity="failure"[^}]*\}\s+1/);
    expect(snapshot).toMatch(/mla_alerts_total\{[^}]*type="retry-exhaustion"[^}]*severity="informational"[^}]*\}\s+1/);
  });

  it('increments mla_forwarded_total by eventType', async () => {
    const metrics = new PromClientMetrics(FUNCTION_NAME);

    metrics.incrementForwarded('FXQUOTE');

    const snapshot = await metrics.render();
    expect(snapshot).toMatch(/mla_forwarded_total\{[^}]*event_type="FXQUOTE"[^}]*\}\s+1/);
  });

  it('keeps two instances independent - no shared, module-level registry', async () => {
    const first = new PromClientMetrics(FUNCTION_NAME);
    const second = new PromClientMetrics(FUNCTION_NAME);

    first.incrementForwarded('QUOTE');

    const secondSnapshot = await second.render();
    expect(secondSnapshot).not.toMatch(/mla_forwarded_total\{[^}]*\}\s+1/);
  });
});
