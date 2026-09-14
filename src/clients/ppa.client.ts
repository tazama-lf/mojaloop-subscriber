// SPDX-License-Identifier: Apache-2.0
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import * as http from 'node:http';
import * as https from 'node:https';
import type { IncomingMessage } from 'node:http';
import { resolvePpaEndpoint } from '../services/ppa-routing.service';
import type { Configuration } from '../interfaces/config.interface';
import type { EventEnvelope } from '../interfaces/event-envelope.interface';
import type { Logger } from '../interfaces/logger.interface';
import type { PpaClient, PpaDeliveryResult } from '../interfaces/ppa.interface';

/**
 * The `PpaClient` port's only implementation.
 * Certs read once at construction.
 */
export class HttpsPpaClient implements PpaClient {
  private readonly host: string;
  private readonly port: string;
  private readonly timeoutMs: number;
  private readonly tlsOptions: { readonly key: Buffer; readonly cert: Buffer; readonly ca: Buffer };
  private readonly logger: Logger;
  /** Parsed once, alongside `host`/`port` above - see `PpaConfig.healthBaseUrl`'s own comment for why `probeReady` reaches a genuinely different place, not just a different path on `baseUrl`. */
  private readonly healthUrl: URL;

  constructor(
    config: Pick<Configuration['ppa'], 'baseUrl' | 'healthBaseUrl' | 'timeoutMs' | 'clientCertPath' | 'clientKeyPath' | 'caCertPath'>,
    logger: Logger,
  ) {
    this.logger = logger;
    const url = new URL(config.baseUrl);
    this.host = url.hostname;
    this.port = url.port;
    this.healthUrl = new URL(config.healthBaseUrl);
    this.timeoutMs = config.timeoutMs;
    this.tlsOptions = {
      key: readFileSync(config.clientKeyPath),
      cert: readFileSync(config.clientCertPath),
      ca: readFileSync(config.caCertPath),
    };
    this.logger.debug(`PPA client configured for ${this.host}:${this.port}, ${String(this.timeoutMs)}ms per-call timeout`, {
      serviceOperation: 'ppa',
    });
  }

  async deliver(envelope: EventEnvelope): Promise<PpaDeliveryResult> {
    const path = resolvePpaEndpoint(envelope.eventType);
    const body = JSON.stringify(envelope);

    const stage: ConnectionStage = { tcpConnected: false, timedOut: false };
    const controller = new AbortController();
    const timer = setTimeout(() => {
      stage.timedOut = true;
      controller.abort();
    }, this.timeoutMs);

    const req = https.request({
      host: this.host,
      port: this.port,
      path,
      method: 'POST',
      headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) },
      signal: controller.signal,
      ...this.tlsOptions,
    });

    req.on('socket', (socket) => {
      socket.once('connect', () => {
        stage.tcpConnected = true;
      });
    });

    req.write(body);
    req.end();

    try {
      const args = (await once(req, 'response')) as unknown[];
      const res = args[0] as IncomingMessage;

      const chunks: Buffer[] = [];
      for await (const chunk of res as AsyncIterable<Buffer>) {
        chunks.push(chunk);
      }
      return classifyHttpStatus(res.statusCode ?? HTTP_STATUS_UNKNOWN, Buffer.concat(chunks).toString());
    } catch (err) {
      if (stage.timedOut) return { outcome: 'timeout', timeoutMs: this.timeoutMs };
      return classifyTransportError(err as NodeJS.ErrnoException, stage);
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * `healthUrl`, not `host`/`port` - a genuinely different destination, per
   * `PpaConfig.healthBaseUrl`'s own comment (core-knowledge.md §6.2: mTLS is
   * required on the four POST endpoints, not named for either GET health
   * endpoint). No client certificate is ever presented here, on either
   * protocol; `https:` still verifies the server against the same CA
   * `deliver` trusts (the one PPA relationship this client has), `http:`
   * carries no TLS options at all - the shape `ppa-stub`'s own plain
   * control/health listener needs locally. Same per-call timeout as
   * `deliver`. No HTTP-status classification, no request body - the caller
   * (the tripped-breaker reprobe path, qa-review-findings.md F-05) only
   * needs a boolean; any failure - non-200, a timeout, a transport error -
   * reads as "not ready", since a probe result is never logged with a
   * reason of its own the way a `deliver` outcome is.
   */
  async probeReady(): Promise<boolean> {
    const controller = new AbortController();
    const timer = setTimeout(() => {
      controller.abort();
    }, this.timeoutMs);

    try {
      const secure = this.healthUrl.protocol === 'https:';
      const options: https.RequestOptions = {
        host: this.healthUrl.hostname,
        port: this.healthUrl.port,
        path: '/health/ready',
        method: 'GET',
        signal: controller.signal,
        ...(secure ? { ca: this.tlsOptions.ca } : {}),
      };
      const req = secure ? https.request(options) : http.request(options);
      req.end();

      const args = (await once(req, 'response')) as unknown[];
      const res = args[0] as IncomingMessage;
      res.resume(); // discard the body - only the status matters here.
      return res.statusCode === HTTP_OK;
    } catch {
      return false;
    } finally {
      clearTimeout(timer);
    }
  }
}

interface ConnectionStage {
  tcpConnected: boolean;
  timedOut: boolean;
}

const HTTP_STATUS_UNKNOWN = 0;
const HTTP_OK = 200;
const HTTP_CLIENT_ERROR_MIN = 400;
const HTTP_SERVER_ERROR_MIN = 500;

/**
 * only ever describe 200/4xx/5xx
 * Anything else - a stray 1xx/2xx-not-200/3xx from a
 * misbehaving proxy, say - is neither a success nor something retrying could
 * ever fix on its own, so it is treated as a server-error.
 */
const classifyHttpStatus = (status: number, body: string): PpaDeliveryResult => {
  if (status === HTTP_OK) return { outcome: 'success' };
  if (status >= HTTP_SERVER_ERROR_MIN) return { outcome: 'server-error', status, body };
  if (status >= HTTP_CLIENT_ERROR_MIN) return { outcome: 'client-error', status, body };
  return { outcome: 'server-error', status, body };
};

const classifyTransportError = (err: NodeJS.ErrnoException, stage: ConnectionStage): PpaDeliveryResult =>
  stage.tcpConnected ? { outcome: 'tls-handshake-failure', reason: err.message } : { outcome: 'network-error', reason: err.message };
