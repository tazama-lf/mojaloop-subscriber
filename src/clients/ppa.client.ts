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

/** A trailing-slash-only path (the default for any URL with no explicit path) carries nothing to prepend. */
const pathPrefix = (url: URL): string => {
  if (url.search !== '' || url.hash !== '') {
    throw new Error(`PPA URL must not contain a query string or fragment: ${url.toString()}`);
  }
  return url.pathname === '/' ? '' : url.pathname.replace(/\/+$/, '');
};

/**
 * The `PpaClient` port's only implementation.
 * Certs read once at construction - skipped entirely when `mtlsDisabled` (PPA_MTLS_DISABLED).
 */
export class HttpsPpaClient implements PpaClient {
  private readonly host: string;
  private readonly port: string;
  private readonly basePath: string;
  private readonly timeoutMs: number;
  /** `undefined` exactly when `mtlsDisabled` is set - `deliver()` branches on `mtlsDisabled` itself, never on this being present, so the two can never drift apart. */
  private readonly tlsOptions?: { readonly key: Buffer; readonly cert: Buffer; readonly ca: Buffer };
  private readonly mtlsDisabled: boolean;
  private readonly logger: Logger;
  private readonly healthUrl: URL;
  private readonly healthBasePath: string;

  constructor(
    config: Pick<
      Configuration['ppa'],
      'baseUrl' | 'healthBaseUrl' | 'timeoutMs' | 'mtlsDisabled' | 'clientCertPath' | 'clientKeyPath' | 'caCertPath'
    >,
    logger: Logger,
  ) {
    this.logger = logger;
    const url = new URL(config.baseUrl);
    this.host = url.hostname;
    this.port = url.port;
    this.basePath = pathPrefix(url);
    this.healthUrl = new URL(config.healthBaseUrl);
    this.healthBasePath = pathPrefix(this.healthUrl);
    this.timeoutMs = config.timeoutMs;
    this.mtlsDisabled = config.mtlsDisabled;
    this.tlsOptions = config.mtlsDisabled
      ? undefined
      : {
          key: readFileSync(config.clientKeyPath),
          cert: readFileSync(config.clientCertPath),
          ca: readFileSync(config.caCertPath),
        };
    this.logger.debug(`PPA client configured for ${this.host}:${this.port}, ${String(this.timeoutMs)}ms per-call timeout`, {
      serviceOperation: 'ppa',
    });
  }

  async deliver(envelope: EventEnvelope): Promise<PpaDeliveryResult> {
    const path = this.basePath + resolvePpaEndpoint(envelope.eventType);
    const body = JSON.stringify(envelope);

    const stage: ConnectionStage = { tcpConnected: false, timedOut: false };
    const controller = new AbortController();
    const timer = setTimeout(() => {
      stage.timedOut = true;
      controller.abort();
    }, this.timeoutMs);

    const options: https.RequestOptions = {
      host: this.host,
      port: this.port,
      path,
      method: 'POST',
      headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) },
      signal: controller.signal,
      ...this.tlsOptions,
    };
    const req = this.mtlsDisabled ? http.request(options) : https.request(options);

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
   * No client cert (health endpoints don't require mTLS, unlike `deliver`'s POSTs).
   * Any failure - non-200, timeout, transport error - just reads as "not ready".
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
        path: `${this.healthBasePath}/health/ready`,
        method: 'GET',
        signal: controller.signal,
        ...(secure && this.tlsOptions !== undefined ? { ca: this.tlsOptions.ca } : {}),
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

/** A stray 1xx/2xx-not-200/3xx (a misbehaving proxy, say) is neither a success nor fixable by retrying, so it's treated as a server-error. */
const classifyHttpStatus = (status: number, body: string): PpaDeliveryResult => {
  if (status === HTTP_OK) return { outcome: 'success' };
  if (status >= HTTP_SERVER_ERROR_MIN) return { outcome: 'server-error', status, body };
  if (status >= HTTP_CLIENT_ERROR_MIN) return { outcome: 'client-error', status, body };
  return { outcome: 'server-error', status, body };
};

const classifyTransportError = (err: NodeJS.ErrnoException, stage: ConnectionStage): PpaDeliveryResult =>
  stage.tcpConnected ? { outcome: 'tls-handshake-failure', reason: err.message } : { outcome: 'network-error', reason: err.message };
