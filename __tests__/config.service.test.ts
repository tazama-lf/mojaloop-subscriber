// SPDX-License-Identifier: Apache-2.0
import { loadConfiguration, type Environment } from '../src/services/config.service';

/**
 * Configuration is the one thing that must fail at boot rather than at first
 * use (plan.md §3.3), so every rejection path below is a test of that contract,
 * not of parsing trivia.
 */

const minimalEnabledKafka: Environment = {
  KAFKA_ENABLED: 'true',
  KAFKA_BROKERS: 'broker-1:9092',
  KAFKA_GROUP_ID: 'cch-mla-dedicated',
  KAFKA_AUDIT_TOPIC: 'topic-event-audit',
};

/**
 * The six security-relevant values that carry no default (qa-review-findings.md
 * F-03) - required in every test below that expects `loadConfiguration` to
 * resolve rather than reject, so each such test still isolates the one thing
 * it actually targets instead of failing on an unrelated missing variable.
 */
const minimalSecurityConfig: Environment = {
  PPA_BASE_URL: 'https://localhost:4443',
  PPA_CLIENT_CERT_PATH: 'tools/ppa-stub/certs/client.crt',
  PPA_CLIENT_KEY_PATH: 'tools/ppa-stub/certs/client.key',
  PPA_CA_CERT_PATH: 'tools/ppa-stub/certs/ca.crt',
  JWS_PUBLIC_KEY_DIR: 'tools/dfsp-keys/store',
  PII_SECRET_PATH: 'tools/pii-secret/generated/local.secret',
};

describe('loadConfiguration', () => {
  describe('defaults', () => {
    it('resolves a complete configuration once the required security values are supplied', () => {
      const config = loadConfiguration(minimalSecurityConfig);

      expect(config.functionName).toBe('cch-mla');
      expect(config.nodeEnv).toBe('dev');
      expect(config.host).toBe('0.0.0.0');
      expect(config.port).toBe(3001);
      expect(config.logLevel).toBe('info');
      expect(config.logPretty).toBe(false);
    });

    it('defaults the Kafka consumer to disabled so the service starts with no broker present', () => {
      const config = loadConfiguration(minimalSecurityConfig);

      expect(config.kafka.enabled).toBe(false);
      expect(config.kafka.brokers).toEqual(['localhost:9092']);
      expect(config.kafka.clientId).toBe('cch-mla');
      expect(config.kafka.groupId).toBe('cch-mla-ingestion');
      expect(config.kafka.fromBeginning).toBe(false);
      // Phase 6 (`plan.md` §9): the mla_consumer_lag poll interval.
      expect(config.kafka.lagPollIntervalMs).toBe(10_000);
    });

    it('defaults the audit topic to the confirmed topic name, not the POC placeholder', () => {
      expect(loadConfiguration(minimalSecurityConfig).kafka.auditTopic).toBe('topic-event-audit');
    });

    it("defaults PPA's own numeric retry/breaker fields to plan.md §8.1's decided values, once the security-relevant fields (F-03) are supplied", () => {
      const { ppa } = loadConfiguration(minimalSecurityConfig);

      expect(ppa).toEqual({
        baseUrl: 'https://localhost:4443',
        // Defaults to baseUrl when unset (qa-review-findings.md F-05).
        healthBaseUrl: 'https://localhost:4443',
        timeoutMs: 2000,
        maxRetries: 3,
        retryBaseMs: 1000,
        circuitBreakerThreshold: 5,
        reprobeIntervalMs: 10_000,
        clientCertPath: 'tools/ppa-stub/certs/client.crt',
        clientKeyPath: 'tools/ppa-stub/certs/client.key',
        caCertPath: 'tools/ppa-stub/certs/ca.crt',
      });
    });

    it("defaults PII's own numeric retry/breaker fields to plan.md §7.1 #1 / §8.1 #2's recommended defaults, once the security-relevant fields (F-03) are supplied", () => {
      expect(loadConfiguration(minimalSecurityConfig).pii).toEqual({
        secretPath: 'tools/pii-secret/generated/local.secret',
        maxRetries: 3,
        retryBaseMs: 1000,
        circuitBreakerThreshold: 5,
        reprobeIntervalMs: 10_000,
      });
    });

    it("defaults JWS's own numeric retry/breaker fields to mirror PII's, once the security-relevant fields (F-03) are supplied (qa-review-findings.md F-01)", () => {
      expect(loadConfiguration(minimalSecurityConfig).jws).toEqual({
        publicKeyDir: 'tools/dfsp-keys/store',
        maxRetries: 3,
        retryBaseMs: 1000,
        circuitBreakerThreshold: 5,
        reprobeIntervalMs: 10_000,
        watchRetryIntervalMs: 10_000,
        reloadDebounceMs: 250,
      });
    });

    it('reads from process.env when no environment is supplied', () => {
      const original = { ...process.env };
      Object.assign(process.env, minimalSecurityConfig, { FUNCTION_NAME: 'from-process-env' });
      try {
        expect(loadConfiguration().functionName).toBe('from-process-env');
      } finally {
        process.env = original;
      }
    });

    it("defaults the alert sink to metrics-only - no webhook URL, per plan.md §9's own Blocked note that R-37 (destination/routing) is still open with CCH", () => {
      expect(loadConfiguration(minimalSecurityConfig).alert).toEqual({ webhookUrl: undefined, webhookTimeoutMs: 3000 });
    });
  });

  describe('alert (Phase 6 §9 checklist item 4)', () => {
    it('reads a configured webhook URL and timeout - the sink is configurable (N6), never a guessed destination', () => {
      const config = loadConfiguration({
        ...minimalSecurityConfig,
        ALERT_WEBHOOK_URL: 'https://alerts.example/hooks/cch-mla',
        ALERT_WEBHOOK_TIMEOUT_MS: '5000',
      });

      expect(config.alert).toEqual({ webhookUrl: 'https://alerts.example/hooks/cch-mla', webhookTimeoutMs: 5000 });
    });
  });

  describe('supplied values', () => {
    it('takes every supplied value over its default', () => {
      const config = loadConfiguration({
        ...minimalEnabledKafka,
        FUNCTION_NAME: 'mla-one',
        NODE_ENV: 'production',
        HOST: '127.0.0.1',
        PORT: '8080',
        LOG_LEVEL: 'debug',
        LOG_PRETTY: 'true',
        KAFKA_CLIENT_ID: 'mla-client',
        KAFKA_FROM_BEGINNING: 'true',
        PPA_BASE_URL: 'https://ppa.internal:8443',
        PPA_HEALTH_BASE_URL: 'http://ppa-health.internal:8080',
        PPA_TIMEOUT_MS: '2500',
        PPA_MAX_RETRIES: '5',
        PPA_RETRY_BASE_MS: '250',
        PPA_CIRCUIT_BREAKER_THRESHOLD: '8',
        PPA_REPROBE_INTERVAL_MS: '30000',
        PPA_CLIENT_CERT_PATH: '/mnt/ppa-mtls/client.crt',
        PPA_CLIENT_KEY_PATH: '/mnt/ppa-mtls/client.key',
        PPA_CA_CERT_PATH: '/mnt/ppa-mtls/ca.crt',
        JWS_PUBLIC_KEY_DIR: '/mnt/dfsp-keys',
        JWS_MAX_RETRIES: '6',
        JWS_RETRY_BASE_MS: '750',
        JWS_CIRCUIT_BREAKER_THRESHOLD: '9',
        JWS_REPROBE_INTERVAL_MS: '45000',
        JWS_WATCH_RETRY_INTERVAL_MS: '20000',
        JWS_RELOAD_DEBOUNCE_MS: '500',
        PII_SECRET_PATH: '/mnt/secrets/pii.key',
        PII_MAX_RETRIES: '4',
        PII_RETRY_BASE_MS: '500',
        PII_CIRCUIT_BREAKER_THRESHOLD: '7',
        PII_REPROBE_INTERVAL_MS: '15000',
        KAFKA_LAG_POLL_INTERVAL_MS: '5000',
      });

      expect(config.functionName).toBe('mla-one');
      expect(config.nodeEnv).toBe('production');
      expect(config.host).toBe('127.0.0.1');
      expect(config.port).toBe(8080);
      expect(config.logLevel).toBe('debug');
      expect(config.logPretty).toBe(true);
      expect(config.kafka.clientId).toBe('mla-client');
      expect(config.kafka.fromBeginning).toBe(true);
      expect(config.kafka.lagPollIntervalMs).toBe(5000);
      expect(config.ppa.baseUrl).toBe('https://ppa.internal:8443');
      expect(config.ppa.healthBaseUrl).toBe('http://ppa-health.internal:8080');
      expect(config.ppa.timeoutMs).toBe(2500);
      expect(config.ppa.maxRetries).toBe(5);
      expect(config.ppa.retryBaseMs).toBe(250);
      expect(config.ppa.circuitBreakerThreshold).toBe(8);
      expect(config.ppa.reprobeIntervalMs).toBe(30_000);
      expect(config.ppa.clientCertPath).toBe('/mnt/ppa-mtls/client.crt');
      expect(config.ppa.clientKeyPath).toBe('/mnt/ppa-mtls/client.key');
      expect(config.ppa.caCertPath).toBe('/mnt/ppa-mtls/ca.crt');
      expect(config.jws.publicKeyDir).toBe('/mnt/dfsp-keys');
      expect(config.jws.maxRetries).toBe(6);
      expect(config.jws.retryBaseMs).toBe(750);
      expect(config.jws.circuitBreakerThreshold).toBe(9);
      expect(config.jws.reprobeIntervalMs).toBe(45_000);
      expect(config.jws.watchRetryIntervalMs).toBe(20_000);
      expect(config.jws.reloadDebounceMs).toBe(500);
      expect(config.pii.secretPath).toBe('/mnt/secrets/pii.key');
      expect(config.pii.maxRetries).toBe(4);
      expect(config.pii.retryBaseMs).toBe(500);
      expect(config.pii.circuitBreakerThreshold).toBe(7);
      expect(config.pii.reprobeIntervalMs).toBe(15_000);
    });

    it('treats an empty or whitespace-only value as unset', () => {
      const config = loadConfiguration({ ...minimalSecurityConfig, FUNCTION_NAME: '', HOST: '   ' });

      expect(config.functionName).toBe('cch-mla');
      expect(config.host).toBe('0.0.0.0');
    });

    it('trims surrounding whitespace', () => {
      expect(loadConfiguration({ ...minimalSecurityConfig, FUNCTION_NAME: '  mla-one  ' }).functionName).toBe('mla-one');
    });

    it('accepts a log level in any case', () => {
      expect(loadConfiguration({ ...minimalSecurityConfig, LOG_LEVEL: 'WARN' }).logLevel).toBe('warn');
    });

    it('splits a broker list and trims each entry', () => {
      const config = loadConfiguration({ ...minimalSecurityConfig, KAFKA_BROKERS: ' a:9092 , b:9092 ,, c:9092 ' });

      expect(config.kafka.brokers).toEqual(['a:9092', 'b:9092', 'c:9092']);
    });
  });

  describe('required security-relevant configuration (qa-review-findings.md F-03)', () => {
    it.each([
      ['PPA_BASE_URL'],
      ['PPA_CLIENT_CERT_PATH'],
      ['PPA_CLIENT_KEY_PATH'],
      ['PPA_CA_CERT_PATH'],
      ['JWS_PUBLIC_KEY_DIR'],
      ['PII_SECRET_PATH'],
    ])("refuses to resolve when %s is missing, never falling back to this repo's own local-harness value", (name) => {
      const env: Environment = { ...minimalSecurityConfig, [name]: undefined };

      expect(() => loadConfiguration(env)).toThrow(`Required environment variable ${name} is not set`);
    });

    it('refuses to resolve from a completely empty environment', () => {
      expect(() => loadConfiguration({})).toThrow('Required environment variable PPA_BASE_URL is not set');
    });
  });

  describe('required when the consumer is enabled', () => {
    it('accepts an enabled consumer with every required value present', () => {
      const config = loadConfiguration({ ...minimalSecurityConfig, ...minimalEnabledKafka });

      expect(config.kafka.enabled).toBe(true);
      expect(config.kafka.groupId).toBe('cch-mla-dedicated');
      expect(config.kafka.auditTopic).toBe('topic-event-audit');
      expect(config.kafka.brokers).toEqual(['broker-1:9092']);
    });

    it.each([['KAFKA_BROKERS'], ['KAFKA_GROUP_ID'], ['KAFKA_AUDIT_TOPIC']])(
      'refuses to resolve when %s is missing and the consumer is enabled',
      (name) => {
        const env: Environment = { ...minimalEnabledKafka, [name]: undefined };

        expect(() => loadConfiguration(env)).toThrow(`Required environment variable ${name} is not set`);
      },
    );

    it('rejects a broker list that resolves to no brokers', () => {
      expect(() => loadConfiguration({ ...minimalEnabledKafka, KAFKA_BROKERS: ' , , ' })).toThrow(
        'KAFKA_BROKERS must list at least one broker',
      );
    });
  });

  describe('malformed values are fatal, never silently defaulted', () => {
    it('rejects a non-numeric number', () => {
      expect(() => loadConfiguration({ ...minimalSecurityConfig, PPA_TIMEOUT_MS: 'soon' })).toThrow(
        'Environment variable PPA_TIMEOUT_MS must be a number, got "soon"',
      );
    });

    it('rejects a boolean that is neither "true" nor "false"', () => {
      expect(() => loadConfiguration({ KAFKA_ENABLED: 'yes' })).toThrow(
        'Environment variable KAFKA_ENABLED must be "true" or "false", got "yes"',
      );
    });

    it.each([['0'], ['65536'], ['3001.5']])('rejects PORT=%s as out of range or non-integer', (port) => {
      expect(() => loadConfiguration({ PORT: port })).toThrow('Environment variable PORT must be an integer between 1 and 65535');
    });

    it('rejects an unrecognised log level rather than falling back to info', () => {
      expect(() => loadConfiguration({ LOG_LEVEL: 'chatty' })).toThrow('Environment variable LOG_LEVEL must be one of');
    });
  });
});
