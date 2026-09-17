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
import {
  createHealthProvider,
  resolveJwsKeyStoreReadiness,
  resolveKafkaReadiness,
  resolvePiiSecretReadiness,
} from './services/health.service';
import { CircuitBreaker } from './services/circuit-breaker.service';
import { createIngestionHandler } from './services/ingestion-consumer.service';
import { ParkRegistry } from './services/park-registry.service';
import { startParkWatchdog, STALLED_AFTER_INTERVALS } from './services/park-watchdog.service';
import { PpaCircuitBreaker } from './services/ppa-circuit-breaker.service';

/**
 * Composition root: reads configuration, builds the clients, injects them, and
 * starts the service. It is the only place anything is constructed
 */

const EXIT_CODE_OK = 0;
const EXIT_CODE_ERROR = 1;

/** Fixed fallback logger for reporting config errors before the real logger can be built. */
const bootstrapLogger = new LoggerService('cch-mla', 'info', false);

interface Service {
  config: Configuration;
  logger: Logger;
  metrics: Metrics;
  alert: Alert;
  server: FastifyInstance;
  kafka?: KafkaConnection;
  keyStore: FilePublicKeyStoreClient;
  jwsBreaker: CircuitBreaker;
  secretStore: FilePiiSecretClient;
  piiBreaker: CircuitBreaker;
  ppaClient: PpaClient;
  ppaBreaker: PpaCircuitBreaker;
  /** qa-review-findings.md F-10: process-local record of which partitions are parked, shared by every reprobe loop and by `parkWatchdog` below. */
  parkRegistry: ParkRegistry;
  /** Set once `start()` runs it - stopped from `shutdown()` so it does not itself become one more timer left running after `SIGTERM`. */
  parkWatchdog?: { stop: () => void };
}

const build = (): Service => {
  const config = loadConfiguration();
  const logger = new LoggerService(config.functionName, config.logLevel, config.logPretty);

  const metrics = new PromClientMetrics(config.functionName);
  metrics.setJwsValidationBypassed(config.jws.validationDisabled);
  if (config.jws.validationDisabled) {
    logger.warn(
      'JWS_VALIDATION_DISABLED=true - signature verification is BYPASSED. Every record is treated as signature-valid. This must only run for an explicitly agreed testing window.',
      { serviceOperation: 'start' },
    );
  }
  const alert = new WebhookAlertClient(config.alert, metrics, logger);
  const kafka = config.kafka.enabled ? new KafkaClient(config.kafka, logger, metrics) : undefined;
  const keyStore = new FilePublicKeyStoreClient(
    config.jws.publicKeyDir,
    logger,
    config.jws.watchRetryIntervalMs,
    config.jws.reloadDebounceMs,
  );
  // Process-wide, not per-partition: a single in-process resource every partition's JWS check reads identically.
  const jwsBreaker = new CircuitBreaker(config.jws.circuitBreakerThreshold);
  const secretStore = new FilePiiSecretClient(config.pii.secretPath, logger);
  const piiBreaker = new CircuitBreaker(config.pii.circuitBreakerThreshold);
  metrics.setPpaMtlsBypassed(config.ppa.mtlsDisabled);
  if (config.ppa.mtlsDisabled) {
    logger.warn(
      'PPA_MTLS_DISABLED=true - PPA delivery is UNAUTHENTICATED plain HTTP, no client certificate. This must only run for an explicitly agreed testing window.',
      { serviceOperation: 'start' },
    );
  }
  const ppaClient = new HttpsPpaClient(config.ppa, logger);
  const ppaBreaker = new PpaCircuitBreaker(config.ppa.circuitBreakerThreshold);
  const parkRegistry = new ParkRegistry();

  const health = createHealthProvider(
    config.functionName,
    () => resolveKafkaReadiness(config.kafka.enabled, kafka?.isConnected() ?? false),
    () => resolvePiiSecretReadiness(secretStore.getSecret().outcome === 'available'),
    () => resolveJwsKeyStoreReadiness(keyStore.isLoaded()),
  );

  return {
    config,
    logger,
    metrics,
    alert,
    server: createHttpServer(health, metrics),
    kafka,
    keyStore,
    jwsBreaker,
    secretStore,
    piiBreaker,
    ppaClient,
    ppaBreaker,
    parkRegistry,
  };
};

/**
 * A broker that is unreachable at startup is transient, not fatal: the service
 * stays up and reports `/health/ready` DOWN so the orchestrator keeps it out of
 * rotation.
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
        jwsRetry: service.config.jws,
        jwsBreaker: service.jwsBreaker,
        jwsValidationDisabled: service.config.jws.validationDisabled,
        piiRetry: service.config.pii,
        piiBreaker: service.piiBreaker,
        ppaClient: service.ppaClient,
        ppaRetry: service.config.ppa,
        ppaBreaker: service.ppaBreaker,
        parkRegistry: service.parkRegistry,
      }),
    );
  } catch (err) {
    service.logger.error('Kafka consumer failed to connect/subscribe/run at startup', err, { serviceOperation: 'start' });
  }
};

/** Interval derives from the configured reprobe intervals so the watchdog's cadence matches its own staleness threshold. */
const startParkWatchdogFor = (service: Service): void => {
  const reprobeIntervalsMs = [
    service.config.jws.reprobeIntervalMs,
    service.config.pii.reprobeIntervalMs,
    service.config.ppa.reprobeIntervalMs,
  ];
  const intervalMs = Math.max(...reprobeIntervalsMs) * STALLED_AFTER_INTERVALS;
  service.parkWatchdog = startParkWatchdog(
    { registry: service.parkRegistry, alert: service.alert, metrics: service.metrics, logger: service.logger },
    intervalMs,
  );
};

const start = async (service: Service): Promise<void> => {
  await service.server.listen({ port: service.config.port, host: service.config.host });
  service.logger.log(`Listening on ${service.config.host}:${String(service.config.port)}`, { serviceOperation: 'start' });
  startParkWatchdogFor(service);
  await connectKafka(service);
};

const shutdown = async (service: Service, signal: string): Promise<void> => {
  service.logger.log(`Received ${signal}, shutting down`, { serviceOperation: 'shutdown' });
  try {
    service.parkWatchdog?.stop();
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

  // Node's contract for uncaughtException is synchronous cleanup then exit; continuing
  // leaves the process undefined, so we exit and let the orchestrator restart it clean.
  process.on('uncaughtException', (err) => {
    service.logger.error('uncaughtException - exiting; the orchestrator restarts a clean instance', err, {
      serviceOperation: 'process',
    });
    process.exit(EXIT_CODE_ERROR);
  });

  // Treated the same as uncaughtException: a silently-dead reprobe chain is not safe to run on.
  process.on('unhandledRejection', (err) => {
    service.logger.error(`unhandledRejection: ${util.inspect(err)} - exiting; the orchestrator restarts a clean instance`, err, {
      serviceOperation: 'process',
    });
    process.exit(EXIT_CODE_ERROR);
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
