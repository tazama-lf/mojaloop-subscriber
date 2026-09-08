// SPDX-License-Identifier: Apache-2.0
import * as util from 'node:util';
import type { FastifyInstance } from 'fastify';
import { WebhookAlertClient } from './clients/alert.client';
import { createHttpServer } from './clients/fastify.client';
import { KafkaClient } from './clients/kafka.client';
import { LoggerService } from './clients/logger.client';
import { PromClientMetrics } from './clients/metrics.client';
import { FilePiiSecretClient } from './clients/pii-secret.client';
import { HttpsPpaClient } from './clients/ppa.client';
import { FilePublicKeyStoreClient } from './clients/public-key-store.client';
import type { Alert } from './interfaces/alert.interface';
import type { Configuration } from './interfaces/config.interface';
import type { KafkaConnection } from './interfaces/kafka.interface';
import type { Logger } from './interfaces/logger.interface';
import type { Metrics } from './interfaces/metrics.interface';
import type { PpaClient } from './interfaces/ppa.interface';
import { loadConfiguration } from './services/config.service';
import { createHealthProvider, resolveKafkaReadiness, resolvePiiSecretReadiness } from './services/health.service';
import { CircuitBreaker } from './services/circuit-breaker.service';
import { createIngestionHandler } from './services/ingestion-consumer.service';
import { PpaCircuitBreaker } from './services/ppa-circuit-breaker.service';

/**
 * Composition root: reads configuration, builds the clients, injects them, and
 * starts the service. It is the only place anything is constructed - no service
 * reaches for a module-level singleton (engineering-rules.md §2.1).
 */

const EXIT_CODE_OK = 0;
const EXIT_CODE_ERROR = 1;

/**
 * Used only to report a failure that happens before configuration is available
 * to build the real logger with. Not application configuration - the fixed
 * values here exist so a config error is still reported in structured form
 * rather than through `console`.
 */
const bootstrapLogger = new LoggerService('cch-mla', 'info', false);

interface Service {
  config: Configuration;
  logger: Logger;
  metrics: Metrics;
  alert: Alert;
  server: FastifyInstance;
  kafka?: KafkaConnection;
  keyStore: FilePublicKeyStoreClient;
  secretStore: FilePiiSecretClient;
  piiBreaker: CircuitBreaker;
  ppaClient: PpaClient;
  ppaBreaker: PpaCircuitBreaker;
}

const build = (): Service => {
  const config = loadConfiguration();
  const logger = new LoggerService(config.functionName, config.logLevel, config.logPretty);
  // Phase 6 (`plan.md` §9): one registry, built once here and injected -
  // same composition-root discipline as every other client below. Handed to
  // `KafkaClient` (per-partition lag/pause gauges), the HTTP server (the
  // `/metrics` scrape route), and `createIngestionHandler` (everything else).
  const metrics = new PromClientMetrics(config.functionName);
  // Phase 6's fourth checklist item (`plan.md` §9): built once here, same
  // composition-root discipline as every other client above. The metrics
  // sink is always active (`metrics` above); the webhook sink activates only
  // if `config.alert.webhookUrl` is set (`clients/alert.client.ts`'s own
  // comment) - R-37 (alerting destination/routing) is still open with CCH.
  const alert = new WebhookAlertClient(config.alert, metrics, logger);
  const kafka = config.kafka.enabled ? new KafkaClient(config.kafka, logger, metrics) : undefined;
  // US-MLA-05: built once here, at the composition root, and injected -
  // never a module-level singleton (engineering-rules.md §2.1). Loads
  // eagerly (its constructor reads the directory synchronously) so a
  // missing/unreadable key directory is visible in the readiness-adjacent
  // logs from the first record, not discovered on the first signature check.
  const keyStore = new FilePublicKeyStoreClient(config.jws.publicKeyDir, logger);
  // US-PII-02: same composition-root discipline as `keyStore` above - built
  // once, injected, loads eagerly so a missing/unreadable secret is visible
  // in `/health/ready` from the first probe, not discovered on the first
  // QUOTE/FXQUOTE record.
  const secretStore = new FilePiiSecretClient(config.pii.secretPath, logger);
  // `plan.md` §7.1 #1 (gate item #1): one breaker, built once here and
  // injected - same composition-root discipline as `keyStore`/`secretStore`
  // above, not a module-level singleton. Deliberately process-wide, not
  // per-partition - see `circuit-breaker.service.ts`'s own comment for why
  // a single shared counter is the correct model for this specific failure
  // domain, unlike `ppaBreaker` below.
  const piiBreaker = new CircuitBreaker(config.pii.circuitBreakerThreshold);
  // US-MLA-06: built once here, same composition-root discipline as every
  // other client above - certs and `baseUrl` are read/parsed once at
  // construction, never per call (`ppa.client.ts`'s own comment).
  const ppaClient = new HttpsPpaClient(config.ppa, logger);
  // `plan.md` §8: one breaker, built once here and injected - deliberately
  // per-partition (`ppa-circuit-breaker.service.ts`'s own comment), unlike
  // `piiBreaker` above.
  const ppaBreaker = new PpaCircuitBreaker(config.ppa.circuitBreakerThreshold);

  const health = createHealthProvider(
    config.functionName,
    () => resolveKafkaReadiness(config.kafka.enabled, kafka?.isConnected() ?? false),
    () => resolvePiiSecretReadiness(secretStore.getSecret().outcome === 'available'),
  );

  return {
    config,
    logger,
    metrics,
    alert,
    server: createHttpServer(health, metrics),
    kafka,
    keyStore,
    secretStore,
    piiBreaker,
    ppaClient,
    ppaBreaker,
  };
};

/**
 * A broker that is unreachable at startup is transient, not fatal: the service
 * stays up and reports `/health/ready` DOWN so the orchestrator keeps it out of
 * rotation.
 *
 * Connect, then join the audit topic's consumer group, then start consuming
 * with `createIngestionHandler` (`services/ingestion-consumer.service.ts`) -
 * Phase 2's own per-record decision (parse → FX-quote-rejection check →
 * canonical selection → classification → payload selection), wired to the
 * real broker for the first time. `kafka.run(...)` resolves once
 * consumption has *started*, not once it ends (kafkajs's own behaviour,
 * confirmed live against the harness in Phase 2's first checklist item) -
 * it does not block startup.
 */
const connectKafka = async (service: Service): Promise<void> => {
  if (service.kafka === undefined) {
    service.logger.log('Kafka disabled - starting without a broker', { serviceOperation: 'start' });
    return;
  }

  try {
    await service.kafka.connect();
    await service.kafka.subscribe();
    await service.kafka.run(
      createIngestionHandler({
        kafka: service.kafka,
        logger: service.logger,
        metrics: service.metrics,
        alert: service.alert,
        keyStore: service.keyStore,
        secretStore: service.secretStore,
        piiRetry: service.config.pii,
        breaker: service.piiBreaker,
        ppaClient: service.ppaClient,
        ppaRetry: service.config.ppa,
        ppaBreaker: service.ppaBreaker,
      }),
    );
  } catch (err) {
    service.logger.error('Kafka consumer failed to connect/subscribe/run at startup', err, { serviceOperation: 'start' });
  }
};

const start = async (service: Service): Promise<void> => {
  await service.server.listen({ port: service.config.port, host: service.config.host });
  service.logger.log(`Listening on ${service.config.host}:${String(service.config.port)}`, { serviceOperation: 'start' });
  await connectKafka(service);
};

/**
 * Stop consuming before closing the HTTP server, never after: an in-flight
 * record still needs its PPA dispatch and offset commit to finish, and tearing
 * the process down underneath it would leave the offset uncommitted for an
 * event the PPA had already accepted (engineering-rules.md N1).
 */
const shutdown = async (service: Service, signal: string): Promise<void> => {
  service.logger.log(`Received ${signal}, shutting down`, { serviceOperation: 'shutdown' });
  try {
    await service.kafka?.disconnect();
    service.keyStore.close();
    await service.server.close();
  } catch (err) {
    service.logger.error('Error during shutdown', err, { serviceOperation: 'shutdown' });
  }
};

const registerSignalHandlers = (service: Service): void => {
  const onSignal = (signal: string) => (): void => {
    shutdown(service, signal)
      .then(() => {
        process.exit(EXIT_CODE_OK);
      })
      .catch((err: unknown) => {
        service.logger.error(`Shutdown on ${signal} failed`, err, { serviceOperation: 'shutdown' });
        process.exit(EXIT_CODE_ERROR);
      });
  };

  process.on('SIGTERM', onSignal('SIGTERM'));
  process.on('SIGINT', onSignal('SIGINT'));

  process.on('uncaughtException', (err) => {
    service.logger.error('uncaughtException', err, { serviceOperation: 'process' });
  });

  process.on('unhandledRejection', (err) => {
    service.logger.error(`unhandledRejection: ${util.inspect(err)}`, err, { serviceOperation: 'process' });
  });
};

/** Invalid configuration is fatal - the service refuses to start rather than run degraded (engineering-rules.md §6.1). */
const bootstrap = async (): Promise<void> => {
  let service: Service;
  try {
    service = build();
  } catch (err) {
    bootstrapLogger.error('Invalid configuration - refusing to start', err, { serviceOperation: 'bootstrap' });
    process.exit(EXIT_CODE_ERROR);
  }

  registerSignalHandlers(service);
  await start(service);
};

bootstrap().catch((err: unknown) => {
  bootstrapLogger.error('Failed to start cch-mla', err, { serviceOperation: 'bootstrap' });
  process.exit(EXIT_CODE_ERROR);
});
