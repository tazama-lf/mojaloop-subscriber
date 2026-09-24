// SPDX-License-Identifier: Apache-2.0
import { EventEmitter } from 'node:events';
import * as http from 'node:http';
import * as https from 'node:https';
import { HttpsPpaClient } from '../src/clients/ppa.client';
import type { Configuration } from '../src/interfaces/config.interface';
import type { EventEnvelope } from '../src/interfaces/event-envelope.interface';
import type { Logger } from '../src/interfaces/logger.interface';

jest.mock('node:http');
jest.mock('node:https');
jest.mock('node:fs', () => ({ readFileSync: jest.fn(() => Buffer.from('fake-cert-material')) }));

/**
 * A `req` double: a plain `EventEmitter` (real `once(req, 'response'/'error')`
 * calls from the client under test attach real listeners to it) plus the two
 * methods `deliver` calls directly. Emission is deferred a tick past
 * `write`/`end` - `HttpsPpaClient.deliver` calls `once(...)` for both events
 * only *after* `req.end()` returns, so a synchronous emit inside `end()`
 * would fire before any listener exists and be silently missed. This
 * mirrors the real `https.ClientRequest`'s own async event timing, not a
 * test-only workaround.
 */
class FakeRequest extends EventEmitter {
  write = jest.fn();
  end = jest.fn();
}

/** A `net.Socket`/`tls.TLSSocket` double - just enough to emit `'connect'`/`'secureConnect'` and carry `connecting`, matching Node's own real socket, which starts `connecting: true` until its `'connect'` event fires. */
class FakeSocket extends EventEmitter {
  connecting = true;
}

interface FakeResponse extends EventEmitter {
  statusCode: number;
  /** `probeReady` drains via `resume()` (a plain discard, unlike `deliver`'s async-iterable read below) - Node's real `IncomingMessage` supports both. */
  resume: jest.Mock;
}

const buildFakeResponse = (statusCode: number, body = ''): FakeResponse => {
  const res = new EventEmitter() as FakeResponse;
  res.statusCode = statusCode;
  res.resume = jest.fn();
  // `deliver` drains `res` via `for await...of` (async-iterable protocol),
  // which Node's own `IncomingMessage` supports as a `Readable`. `EventEmitter`
  // does not implement `Symbol.asyncIterator` on its own, so it is added
  // directly here rather than pulling in a real `Readable` for one field.
  (res as unknown as { [Symbol.asyncIterator]: () => AsyncIterator<Buffer> })[Symbol.asyncIterator] = async function* () {
    if (body !== '') yield Buffer.from(body);
  };
  return res;
};

/**
 * Emits `'socket'` on `write()` (the earliest point `deliver`'s own
 * `req.on('socket', ...)` listener is guaranteed already attached), then the
 * given socket-lifecycle events on the next tick - guaranteed to run before
 * `end()`'s own nextTick-deferred response/error, since `write()` runs
 * before `end()` and Node's nextTick queue is FIFO.
 */
const withSocketLifecycle = (req: FakeRequest, ...socketEvents: string[]): void => {
  const socket = new FakeSocket();
  req.write.mockImplementation(() => {
    req.emit('socket', socket);
    process.nextTick(() => {
      // Node's own socket flips `connecting` to false at the moment 'connect' fires, before listeners run.
      if (socketEvents.includes('connect')) socket.connecting = false;
      socketEvents.forEach((event) => socket.emit(event));
    });
  });
};

const respondWith = (req: FakeRequest, statusCode: number, body = ''): void => {
  req.end.mockImplementation(() => {
    process.nextTick(() => req.emit('response', buildFakeResponse(statusCode, body)));
  });
};

/** TCP never connects - `ECONNREFUSED`, DNS failure, host unreachable. No socket lifecycle events at all. */
const failBeforeConnect = (req: FakeRequest, err: NodeJS.ErrnoException): void => {
  req.end.mockImplementation(() => {
    process.nextTick(() => req.emit('error', err));
  });
};

/** TCP connects, then a failure arrives before any HTTP response - optionally with `'secureConnect'` also having fired first (see the test using `withSecureConnect: true`; both are classified identically, deliberately - see `classifyTransportError`'s own comment for why). */
const failAfterConnect = (req: FakeRequest, err: NodeJS.ErrnoException, withSecureConnect = false): void => {
  withSocketLifecycle(req, ...(withSecureConnect ? ['connect', 'secureConnect'] : ['connect']));
  req.end.mockImplementation(() => {
    process.nextTick(() => req.emit('error', err));
  });
};

const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });

const CONFIG: Pick<
  Configuration['ppa'],
  'baseUrl' | 'healthBaseUrl' | 'timeoutMs' | 'mtlsDisabled' | 'clientCertPath' | 'clientKeyPath' | 'caCertPath' | 'maxSockets'
> = {
  baseUrl: 'https://ppa.internal:4443',
  // Defaults to baseUrl (qa-review-findings.md F-05) - the same host, over https, so probeReady's tests below
  // exercise the same mocked https.request infrastructure deliver's tests already use.
  healthBaseUrl: 'https://ppa.internal:4443',
  timeoutMs: 2000,
  mtlsDisabled: false,
  clientCertPath: '/certs/client.crt',
  clientKeyPath: '/certs/client.key',
  caCertPath: '/certs/ca.crt',
  maxSockets: 32,
};

/**
 * Real `https.request` honours an aborted `signal` by emitting `'error'` on
 * the request - this double reproduces exactly that one behaviour (nothing
 * else `AbortSignal` does) so `deliver`'s own timeout path can be exercised
 * without a real socket. Wired onto whatever `req` the calling test's own
 * `https.request` mock returns, via the `options.signal` `deliver` itself
 * passes to `https.request` - captured here, not fabricated, so a
 * regression that stopped passing `signal` through would fail this rather
 * than the double silently working around it.
 */
const withAbortReproducesError = (req: FakeRequest): void => {
  (https.request as jest.Mock).mockImplementation((options: { signal?: AbortSignal }) => {
    options.signal?.addEventListener('abort', () => {
      process.nextTick(() => req.emit('error', Object.assign(new Error('This operation was aborted'), { name: 'AbortError' })));
    });
    return req;
  });
};

const buildEnvelope = (eventType: EventEnvelope['eventType'] = 'QUOTE'): EventEnvelope => ({
  msgType: 'request',
  eventType,
  id: 'quote-1',
  correlationId: 'corr-1',
  'fspiop-source': 'test-zmw-dfsp',
  'fspiop-destination': 'test-mwk-dfsp',
  body: { amount: { amount: '10', currency: 'ZMW' } },
  timestamp: '2026-09-04T00:00:00.000Z',
});

describe('HttpsPpaClient - the PpaClient port (US-MLA-06)', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  it('reads its mTLS identity once, at construction, never per call', () => {
    const fsModule = jest.requireMock<{ readFileSync: jest.Mock }>('node:fs');
    new HttpsPpaClient(CONFIG, buildLogger());

    expect(fsModule.readFileSync).toHaveBeenCalledTimes(3);
    expect(fsModule.readFileSync).toHaveBeenCalledWith('/certs/client.key');
    expect(fsModule.readFileSync).toHaveBeenCalledWith('/certs/client.crt');
    expect(fsModule.readFileSync).toHaveBeenCalledWith('/certs/ca.crt');
  });

  describe('connection reuse and TLS policy', () => {
    it('builds one https.Agent at construction, with keep-alive, the configured socket ceiling, TLS 1.2 minimum, and explicit certificate validation', () => {
      new HttpsPpaClient(CONFIG, buildLogger());

      expect(https.Agent).toHaveBeenCalledWith(
        expect.objectContaining({ keepAlive: true, maxSockets: 32, minVersion: 'TLSv1.2', rejectUnauthorized: true }),
      );
    });

    it('reuses the same agent across multiple deliver calls, rather than building a new one per call', async () => {
      const req1 = new FakeRequest();
      respondWith(req1, 200);
      const req2 = new FakeRequest();
      respondWith(req2, 200);
      (https.request as jest.Mock).mockReturnValueOnce(req1).mockReturnValueOnce(req2);
      const client = new HttpsPpaClient(CONFIG, buildLogger());
      const agentConstructionCalls = (https.Agent as unknown as jest.Mock).mock.calls.length;

      await client.deliver(buildEnvelope());
      await client.deliver(buildEnvelope());

      expect((https.Agent as unknown as jest.Mock).mock.calls.length).toBe(agentConstructionCalls);
      const [firstCallOptions] = (https.request as jest.Mock).mock.calls[0] as [Record<string, unknown>];
      const [secondCallOptions] = (https.request as jest.Mock).mock.calls[1] as [Record<string, unknown>];
      expect(firstCallOptions.agent).toBe(secondCallOptions.agent);
    });

    it('passes no key/cert/ca directly on the per-call request options - they live on the agent instead', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (https.request as jest.Mock).mockReturnValue(req);

      await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

      const options = (https.request as jest.Mock).mock.calls[0]?.[0] as Record<string, unknown>;
      expect(options.key).toBeUndefined();
      expect(options.cert).toBeUndefined();
      expect(options.ca).toBeUndefined();
      expect(options.agent).toBeDefined();
    });

    it('treats a keep-alive socket handed back from the pool as already connected, so a mid-request failure on it still classifies as a TLS failure rather than a fresh network error', async () => {
      const req = new FakeRequest();
      (https.request as jest.Mock).mockReturnValue(req);
      const reusedSocket = new FakeSocket() as unknown as { connecting: boolean };
      reusedSocket.connecting = false;
      req.end.mockImplementation(() => {
        req.emit('socket', reusedSocket);
        process.nextTick(() => req.emit('error', Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' })));
      });

      const result = await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

      expect(result).toEqual({ outcome: 'tls-handshake-failure', reason: 'socket hang up' });
    });

    it('uses plain http.Agent (no TLS policy) when mtlsDisabled is true, and reuses it for both delivery and health probes', () => {
      new HttpsPpaClient({ ...CONFIG, mtlsDisabled: true }, buildLogger());

      expect(https.Agent).not.toHaveBeenCalled();
      expect(http.Agent).toHaveBeenCalledWith(expect.objectContaining({ keepAlive: true, maxSockets: 32 }));
    });
  });

  describe('PPA_MTLS_DISABLED (dev-only plain-HTTP delivery)', () => {
    const mtlsDisabledConfig = { ...CONFIG, mtlsDisabled: true };

    it('never reads any cert/key material when mtlsDisabled is true', () => {
      const fsModule = jest.requireMock<{ readFileSync: jest.Mock }>('node:fs');
      new HttpsPpaClient(mtlsDisabledConfig, buildLogger());

      expect(fsModule.readFileSync).not.toHaveBeenCalled();
    });

    it('delivers over plain HTTP, with no TLS options, when mtlsDisabled is true', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (http.request as jest.Mock).mockReturnValue(req);

      await new HttpsPpaClient(mtlsDisabledConfig, buildLogger()).deliver(buildEnvelope());

      expect(http.request).toHaveBeenCalledWith(expect.objectContaining({ host: 'ppa.internal', port: '4443', method: 'POST' }));
      const options = (http.request as jest.Mock).mock.calls[0]?.[0] as Record<string, unknown>;
      expect(options.key).toBeUndefined();
      expect(options.cert).toBeUndefined();
      expect(options.ca).toBeUndefined();
      expect(https.request).not.toHaveBeenCalled();
    });

    it('still classifies the plain-HTTP response identically to a real mTLS one', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (http.request as jest.Mock).mockReturnValue(req);

      const result = await new HttpsPpaClient(mtlsDisabledConfig, buildLogger()).deliver(buildEnvelope());

      expect(result).toEqual({ outcome: 'success' });
    });
  });

  it('addresses PPA via one stable host/port parsed from baseUrl, never per-call', async () => {
    const req = new FakeRequest();
    respondWith(req, 200);
    (https.request as jest.Mock).mockReturnValue(req);

    await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

    expect(https.request).toHaveBeenCalledWith(expect.objectContaining({ host: 'ppa.internal', port: '4443', method: 'POST' }));
  });

  it.each([
    ['QUOTE', '/QUOTES'],
    ['FXQUOTE', '/FXQUOTES'],
    ['TRANSFER', '/TRANSFERS'],
    ['FXTRANSFER', '/FXTRANSFERS'],
  ] as const)('POSTs a %s envelope to %s, per the routing table', async (eventType, path) => {
    const req = new FakeRequest();
    respondWith(req, 200);
    (https.request as jest.Mock).mockReturnValue(req);

    await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope(eventType));

    expect(https.request).toHaveBeenCalledWith(expect.objectContaining({ path }));
    expect(req.write).toHaveBeenCalledWith(JSON.stringify(buildEnvelope(eventType)));
  });

  describe('a path prefix on PPA_BASE_URL', () => {
    it('is prepended to the routed endpoint path, not dropped', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (https.request as jest.Mock).mockReturnValue(req);
      const prefixedConfig = { ...CONFIG, baseUrl: 'https://ppa.internal:4443/mla/v1' };

      await new HttpsPpaClient(prefixedConfig, buildLogger()).deliver(buildEnvelope('QUOTE'));

      expect(https.request).toHaveBeenCalledWith(expect.objectContaining({ path: '/mla/v1/QUOTES' }));
    });

    it('strips a trailing slash rather than producing a doubled slash', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (https.request as jest.Mock).mockReturnValue(req);
      const prefixedConfig = { ...CONFIG, baseUrl: 'https://ppa.internal:4443/mla/v1/' };

      await new HttpsPpaClient(prefixedConfig, buildLogger()).deliver(buildEnvelope('QUOTE'));

      expect(https.request).toHaveBeenCalledWith(expect.objectContaining({ path: '/mla/v1/QUOTES' }));
    });

    it('is absent from the routed path when baseUrl carries no path at all', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (https.request as jest.Mock).mockReturnValue(req);

      await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope('QUOTE'));

      expect(https.request).toHaveBeenCalledWith(expect.objectContaining({ path: '/QUOTES' }));
    });

    it('is also prepended to the health probe path, independently of the delivery base path', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (https.request as jest.Mock).mockReturnValue(req);
      const prefixedConfig = { ...CONFIG, baseUrl: 'https://ppa.internal:4443/mla/v1', healthBaseUrl: 'https://ppa.internal:4443/ops' };

      await new HttpsPpaClient(prefixedConfig, buildLogger()).probeReady();

      expect(https.request).toHaveBeenCalledWith(expect.objectContaining({ path: '/ops/health/ready' }));
    });

    it.each(['?a=b', '#fragment'])('rejects a baseUrl carrying %s at construction, before any request is made', (suffix) => {
      const config = { ...CONFIG, baseUrl: `https://ppa.internal:4443/mla/v1${suffix}` };

      expect(() => new HttpsPpaClient(config, buildLogger())).toThrow(/query string or fragment/);
    });

    it.each(['?a=b', '#fragment'])('rejects a healthBaseUrl carrying %s at construction too', (suffix) => {
      const config = { ...CONFIG, healthBaseUrl: `https://ppa.internal:4443/ops${suffix}` };

      expect(() => new HttpsPpaClient(config, buildLogger())).toThrow(/query string or fragment/);
    });
  });

  it('classifies HTTP 200 as success', async () => {
    const req = new FakeRequest();
    respondWith(req, 200);
    (https.request as jest.Mock).mockReturnValue(req);

    const result = await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

    expect(result).toEqual({ outcome: 'success' });
  });

  it('classifies a 4xx as client-error, carrying the status and body', async () => {
    const req = new FakeRequest();
    respondWith(req, 400, '{"error":"schema validation failed"}');
    (https.request as jest.Mock).mockReturnValue(req);

    const result = await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

    expect(result).toEqual({ outcome: 'client-error', status: 400, body: '{"error":"schema validation failed"}' });
  });

  it('classifies a 5xx as server-error, carrying the status and body', async () => {
    const req = new FakeRequest();
    respondWith(req, 503, '{"error":"ppa-stub fault injection: 503"}');
    (https.request as jest.Mock).mockReturnValue(req);

    const result = await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

    expect(result).toEqual({ outcome: 'server-error', status: 503, body: '{"error":"ppa-stub fault injection: 503"}' });
  });

  it('classifies an unexpected status (neither 200 nor 4xx/5xx) as server-error - defensive, ppa-stub never sends this', async () => {
    const req = new FakeRequest();
    respondWith(req, 302);
    (https.request as jest.Mock).mockReturnValue(req);

    const result = await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

    expect(result).toEqual({ outcome: 'server-error', status: 302, body: '' });
  });

  it('falls back to status 0 (never 200, never 4xx/5xx) if Node ever reports no statusCode at all - a defensive branch `IncomingMessage` should never actually leave unset', async () => {
    const req = new FakeRequest();
    req.end.mockImplementation(() => {
      process.nextTick(() => req.emit('response', buildFakeResponse(undefined as unknown as number)));
    });
    (https.request as jest.Mock).mockReturnValue(req);

    const result = await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

    expect(result).toEqual({ outcome: 'server-error', status: 0, body: '' });
  });

  /**
   * Live-verified against a real `ppa-stub` (`rejectUnauthorized: true`)
   * with a genuinely untrusted client cert, in two rounds:
   *
   * 1. A first version matched `err.code`/`err.message` against known
   *    TLS/OpenSSL patterns. It missed the live case entirely - the server
   *    just resets the socket on an unauthorized client cert, surfacing to
   *    Node as a bare `ECONNRESET` / "socket hang up" with **no TLS-specific
   *    wording anywhere** in the code or message.
   * 2. A second version classified on whether `'secureConnect'` fired before
   *    the error. Live-verification showed this was *also* wrong: Node's
   *    server completes the cryptographic handshake (so `'secureConnect'`
   *    fires client-side) and only *then* checks `rejectUnauthorized`,
   *    resetting the socket immediately after if unauthorized - so
   *    `'secureConnect'` firing is not proof the client's certificate was
   *    ever accepted.
   *
   * These tests pin the actual, live-verified replacement: classified on
   * whether TCP ever connected, full stop - using errors with deliberately
   * uninformative text/codes throughout, so a regression back to either
   * earlier approach would fail them.
   */
  it('classifies a failure before TCP ever connects as network-error - nothing was ever there to reject a certificate', async () => {
    const req = new FakeRequest();
    const err = Object.assign(new Error('connect ECONNREFUSED 127.0.0.1:4443'), { code: 'ECONNREFUSED' }) as NodeJS.ErrnoException;
    failBeforeConnect(req, err);
    (https.request as jest.Mock).mockReturnValue(req);

    const result = await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

    expect(result).toEqual({ outcome: 'network-error', reason: err.message });
  });

  it('classifies a failure after TCP connects (secureConnect never fired) as tls-handshake-failure, preserving the reason (R-22) - even with a generic ECONNRESET/"socket hang up" carrying no TLS-specific text at all', async () => {
    const req = new FakeRequest();
    const err = Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' }) as NodeJS.ErrnoException;
    failAfterConnect(req, err);
    (https.request as jest.Mock).mockReturnValue(req);

    const result = await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

    expect(result).toEqual({ outcome: 'tls-handshake-failure', reason: err.message });
  });

  it('classifies a failure after TCP connects as tls-handshake-failure EVEN when secureConnect also fired first - the exact live-verified shape of a real rejected client cert, where secureConnect is not proof of acceptance', async () => {
    const req = new FakeRequest();
    const err = Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' }) as NodeJS.ErrnoException;
    failAfterConnect(req, err, true);
    (https.request as jest.Mock).mockReturnValue(req);

    const result = await new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());

    expect(result).toEqual({ outcome: 'tls-handshake-failure', reason: err.message });
  });

  /**
   * `plan.md` §8's own checklist item: "Per-call timeout, configured
   * independently of the retry budget." `CONFIG.timeoutMs` (2000, matching
   * `plan.md` §8.1 #1's decided default) is the only timing value these
   * tests depend on - `jest.advanceTimersByTimeAsync` advances fake timers
   * past exactly that value, never a real wait.
   */
  describe('per-call timeout (plan.md §8)', () => {
    afterEach(() => {
      jest.useRealTimers();
    });

    it('classifies a call that never gets a response before the timeout as timeout, preserving the configured value', async () => {
      const req = new FakeRequest();
      withAbortReproducesError(req);
      jest.useFakeTimers();

      const resultPromise = new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());
      await jest.advanceTimersByTimeAsync(CONFIG.timeoutMs);

      await expect(resultPromise).resolves.toEqual({ outcome: 'timeout', timeoutMs: CONFIG.timeoutMs });
    });

    it('classifies a timeout as timeout even after TCP connects - never misread as a tls-handshake-failure', async () => {
      const req = new FakeRequest();
      withAbortReproducesError(req);
      withSocketLifecycle(req, 'connect');
      jest.useFakeTimers();

      const resultPromise = new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());
      await jest.advanceTimersByTimeAsync(CONFIG.timeoutMs);

      await expect(resultPromise).resolves.toEqual({ outcome: 'timeout', timeoutMs: CONFIG.timeoutMs });
    });

    it('never fires once a response arrives in time - the timer is cleared on a genuine success, not left dangling', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (https.request as jest.Mock).mockReturnValue(req);
      jest.useFakeTimers();

      const resultPromise = new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());
      await jest.advanceTimersByTimeAsync(1);

      await expect(resultPromise).resolves.toEqual({ outcome: 'success' });
      expect(jest.getTimerCount()).toBe(0);
    });

    it('never fires once an ordinary transport error arrives in time - the timer is cleared there too, not only on success', async () => {
      const req = new FakeRequest();
      const err = Object.assign(new Error('connect ECONNREFUSED 127.0.0.1:4443'), { code: 'ECONNREFUSED' }) as NodeJS.ErrnoException;
      failBeforeConnect(req, err);
      (https.request as jest.Mock).mockReturnValue(req);
      jest.useFakeTimers();

      const resultPromise = new HttpsPpaClient(CONFIG, buildLogger()).deliver(buildEnvelope());
      await jest.advanceTimersByTimeAsync(1);

      await expect(resultPromise).resolves.toEqual({ outcome: 'network-error', reason: err.message });
      expect(jest.getTimerCount()).toBe(0);
    });
  });

  /**
   * `probeReady` (qa-review-findings.md F-05) - used by the tripped-breaker
   * reprobe path once it stops POSTing full envelopes at a PPA it knows is
   * down. Deliberately a plain boolean: unlike `deliver`, no status/body/reason
   * is ever logged for a probe, so there is nothing to classify beyond
   * true/false.
   */
  describe('probeReady (qa-review-findings.md F-05)', () => {
    it('GETs /health/ready at healthBaseUrl (defaulting to the same host/port as baseUrl), with no body and no client certificate - only server verification (core-knowledge.md §6.2: mTLS is required on the four POST endpoints, not either GET health endpoint)', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (https.request as jest.Mock).mockReturnValue(req);

      await new HttpsPpaClient(CONFIG, buildLogger()).probeReady();

      expect(https.request).toHaveBeenCalledWith(
        expect.objectContaining({ host: 'ppa.internal', port: '4443', path: '/health/ready', method: 'GET' }),
      );
      const options = (https.request as jest.Mock).mock.calls[0]?.[0] as Record<string, unknown>;
      expect(options.key).toBeUndefined();
      expect(options.cert).toBeUndefined();
      // The health agent (constructed separately from the delivery agent) carries the CA for server
      // verification only - no client key/cert, since GET health endpoints don't require mTLS.
      const healthAgentOptions = (https.Agent as unknown as jest.Mock).mock.calls[1]?.[0] as Record<string, unknown>;
      expect(healthAgentOptions.key).toBeUndefined();
      expect(healthAgentOptions.cert).toBeUndefined();
      expect(healthAgentOptions.ca).toBeDefined();
      expect(req.write).not.toHaveBeenCalled();
    });

    it('uses plain HTTP, with no TLS options at all, when healthBaseUrl is http: - the shape a local unauthenticated control/health listener needs (tools/ppa-stub/index.ts)', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (http.request as jest.Mock).mockReturnValue(req);

      const plainHealthConfig = { ...CONFIG, healthBaseUrl: 'http://localhost:4001' };
      await new HttpsPpaClient(plainHealthConfig, buildLogger()).probeReady();

      expect(http.request).toHaveBeenCalledWith(
        expect.objectContaining({ host: 'localhost', port: '4001', path: '/health/ready', method: 'GET' }),
      );
      const options = (http.request as jest.Mock).mock.calls[0]?.[0] as Record<string, unknown>;
      expect(options.ca).toBeUndefined();
      expect(https.request).not.toHaveBeenCalled();
    });

    it('resolves true on HTTP 200', async () => {
      const req = new FakeRequest();
      respondWith(req, 200);
      (https.request as jest.Mock).mockReturnValue(req);

      await expect(new HttpsPpaClient(CONFIG, buildLogger()).probeReady()).resolves.toBe(true);
    });

    it.each([503, 500, 400, 302])('resolves false on HTTP %d - anything but 200 reads as not ready', async (status) => {
      const req = new FakeRequest();
      respondWith(req, status);
      (https.request as jest.Mock).mockReturnValue(req);

      await expect(new HttpsPpaClient(CONFIG, buildLogger()).probeReady()).resolves.toBe(false);
    });

    it('resolves false on a transport error - PPA unreachable is exactly "not ready"', async () => {
      const req = new FakeRequest();
      const err = Object.assign(new Error('connect ECONNREFUSED 127.0.0.1:4443'), { code: 'ECONNREFUSED' }) as NodeJS.ErrnoException;
      failBeforeConnect(req, err);
      (https.request as jest.Mock).mockReturnValue(req);

      await expect(new HttpsPpaClient(CONFIG, buildLogger()).probeReady()).resolves.toBe(false);
    });

    describe('per-call timeout', () => {
      afterEach(() => {
        jest.useRealTimers();
      });

      it('resolves false if no response arrives before the timeout - never throws, never hangs the reprobe loop', async () => {
        const req = new FakeRequest();
        withAbortReproducesError(req);
        jest.useFakeTimers();

        const resultPromise = new HttpsPpaClient(CONFIG, buildLogger()).probeReady();
        await jest.advanceTimersByTimeAsync(CONFIG.timeoutMs);

        await expect(resultPromise).resolves.toBe(false);
      });

      it('clears its timer on a genuine response, not left dangling', async () => {
        const req = new FakeRequest();
        respondWith(req, 200);
        (https.request as jest.Mock).mockReturnValue(req);
        jest.useFakeTimers();

        const resultPromise = new HttpsPpaClient(CONFIG, buildLogger()).probeReady();
        await jest.advanceTimersByTimeAsync(1);

        await expect(resultPromise).resolves.toBe(true);
        expect(jest.getTimerCount()).toBe(0);
      });
    });
  });
});
