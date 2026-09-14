// SPDX-License-Identifier: Apache-2.0
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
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

  constructor(
    config: Pick<Configuration['ppa'], 'baseUrl' | 'timeoutMs' | 'clientCertPath' | 'clientKeyPath' | 'caCertPath'>,
    logger: Logger,
  ) {
    this.logger = logger;
    const url = new URL(config.baseUrl);
    this.host = url.hostname;
    this.port = url.port;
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
