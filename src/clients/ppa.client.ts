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
 * The `PpaClient` port's only implementation (US-MLA-06). Certs read once at
 * construction, like `FilePublicKeyStoreClient`'s directory read and
 * `FilePiiSecretClient`'s secret read - never per-call file I/O on the hot
 * path. `baseUrl` is parsed once too, giving a single stable
 * host/port pair - core-knowledge.md §3.4's "a single stable service name /
 * load-balancer address, never individual replica addresses" - `deliver`
 * never takes an address as an argument.
 *
 * **The retry/park/breaker state machine is not built here** - `plan.md`
 * §8's own checklist keeps it a separate item, and this class's own job
 * stops at "send one request, classify what came back".
 * `ingestion-consumer.service.ts` is where that gets composed on top, the
 * same layering `envelope-pipeline.service.ts` (pure) versus
 * `ingestion-consumer.service.ts` (orchestration) already established. The
 * per-call timeout below IS built here, deliberately: it is this class's own
 * "send one request" job, not the retry loop's - the same reason
 * `classifyTransportError` (TLS-handshake vs. network error) lives here
 * rather than one layer up.
 *
 * No `new Promise` anywhere in this class (a real, repo-wide constraint -
 * see `tools/verify-tokenization/run.ts`'s own comment on why): `once`
 * promisifies both the `'response'` and `'error'` events, raced against each
 * other so a transport failure and a genuine HTTP response are told apart
 * without a hand-rolled executor. The timeout below uses the same
 * discipline - `AbortController` plus a real `setTimeout`, not a
 * `Promise.race` against a timer promise.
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

    // `AbortController` rather than `req.setTimeout`/a socket-idle timer:
    // this needs to bound the *whole* call (connect + handshake + wait for
    // response + drain the body), not just idle time on an already-open
    // socket, and to do so with one signal `https.request` itself honours -
    // see `stage.timedOut` below for why the fired-or-not distinction is
    // tracked directly rather than re-derived from the resulting error.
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

    // Tracks whether the underlying TCP connection ever succeeded, using the
    // socket's own `'connect'` event rather than guessing from an error's
    // code/message - see `classifyTransportError`'s own comment for why this
    // is the one reliable signal available here, and why `'secureConnect'`
    // (tried first) is not.
    req.on('socket', (socket) => {
      socket.once('connect', () => {
        stage.tcpConnected = true;
      });
    });

    req.write(body);
    req.end();

    try {
      // `events.once()`'s own documented behaviour: waiting for one event on
      // an `EventEmitter` also installs an internal 'error' listener, and
      // the returned promise rejects with that error if it fires first -
      // exactly the "response, or the reason it never arrived" branch this
      // needs, with no separate `Promise.race` against a second `once(req,
      // 'error')` call required (that shape was tried first and rejected: a
      // second explicit `once(..., 'error')` competes with this same
      // built-in listener, and whichever `once()` call loses the race still
      // rejects on its own, unhandled, since only the winner is awaited).
      // A timeout firing mid-wait aborts `req`, which surfaces here as this
      // same `'error'` - caught below, not raced separately.
      const args = (await once(req, 'response')) as unknown[];
      const res = args[0] as IncomingMessage;

      const chunks: Buffer[] = [];
      // The timeout stays armed across the body drain too, not just the
      // wait for headers - `for await` throws the same abort-driven error
      // here if the timeout fires mid-body, caught by the same branch below.
      for await (const chunk of res as AsyncIterable<Buffer>) {
        chunks.push(chunk);
      }
      return classifyHttpStatus(res.statusCode ?? HTTP_STATUS_UNKNOWN, Buffer.concat(chunks).toString());
    } catch (err) {
      // `stage.timedOut` - set by this method's own timer callback, not
      // re-derived from `err`'s code/message - is what tells a genuine
      // timeout apart from every other transport failure `classifyTransportError`
      // already handles; the same "track the signal directly, don't parse
      // the error" discipline `classifyTransportError`'s own comment
      // explains for TLS-handshake classification.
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
 * `ppa-stub` and the FSD only ever describe 200/4xx/5xx (`routes.ts`'s own
 * three response shapes). Anything else - a stray 1xx/2xx-not-200/3xx from a
 * misbehaving proxy, say - is neither a success nor something retrying could
 * ever fix on its own, so it is treated as a server-error rather than left
 * unclassified. Defensive, not expected to fire against `ppa-stub` or a
 * correctly-behaving PPA - the same posture `envelope-pipeline.service.ts`'s
 * own schema-validation backstop takes.
 */
const classifyHttpStatus = (status: number, body: string): PpaDeliveryResult => {
  if (status === HTTP_OK) return { outcome: 'success' };
  if (status >= HTTP_SERVER_ERROR_MIN) return { outcome: 'server-error', status, body };
  if (status >= HTTP_CLIENT_ERROR_MIN) return { outcome: 'client-error', status, body };
  return { outcome: 'server-error', status, body };
};

/**
 * **Classified on whether TCP ever connected, not on parsing the error's
 * code/message, and not on whether `'secureConnect'` fired either** - both
 * approaches were tried first and live-verification against a real
 * `ppa-stub` (`rejectUnauthorized: true`) with a genuinely untrusted client
 * cert ruled both out:
 *
 * - A text/code heuristic (matching known TLS/OpenSSL error codes and
 *   message wording) missed the case entirely: the server just resets the
 *   socket on an unauthorized client cert, surfacing to Node as a bare
 *   `ECONNRESET` / "socket hang up" with **no TLS-specific wording anywhere**
 *   in the code or message.
 * - `'secureConnect'` firing is **not** proof the client's certificate was
 *   accepted, discovered the same way: Node's TLS server completes the
 *   cryptographic handshake first (so `'secureConnect'` fires client-side)
 *   and only *then* checks `rejectUnauthorized` at the application layer,
 *   resetting the socket immediately after if the peer isn't authorized -
 *   which is indistinguishable, client-side, from `'secureConnect'` firing
 *   normally followed by any other unrelated post-handshake reset.
 *
 * **TCP connecting at all is the one signal genuinely available here.** If
 * it never did (`ECONNREFUSED`, DNS failure, host unreachable), nothing was
 * ever there to reject a certificate - `network-error`, confidently. If it
 * did, and the request still never got an HTTP response, that is exactly
 * the shape a certificate rejection takes in this system (MLA only ever
 * talks to one, always-mTLS endpoint) - `tls-handshake-failure`. This does
 * mean a genuinely unrelated failure after TCP connects (the server process
 * dying between accepting the connection and responding, say) is also
 * classified this way - accepted, since both outcomes are fed into the same
 * transient retry/breaker path regardless (US-MLA-06's own AC), so the only
 * cost of this imprecision is the alert's wording, never behaviour, and
 * erring toward surfacing a possible certificate issue is the safer default
 * for exactly the scenario R-22 exists to catch.
 */
const classifyTransportError = (err: NodeJS.ErrnoException, stage: ConnectionStage): PpaDeliveryResult =>
  stage.tcpConnected ? { outcome: 'tls-handshake-failure', reason: err.message } : { outcome: 'network-error', reason: err.message };
