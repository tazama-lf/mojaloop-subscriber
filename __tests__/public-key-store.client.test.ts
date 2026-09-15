// SPDX-License-Identifier: Apache-2.0
import { generateKeyPairSync } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { FilePublicKeyStoreClient } from '../src/clients/public-key-store.client';
import type { Logger } from '../src/interfaces/logger.interface';

/**
 * Tested against a real temporary directory, not a fake filesystem - this
 * class *is* the I/O adapter (engineering-rules.md §2.3's "an interface, an
 * implementation, and a fake" - this file proves the implementation itself,
 * the way `kafka.client.ts`'s own live verification does for the broker).
 * `fs.watch`'s hot-reload is genuinely exercised, not mocked, because "adding
 * a DFSP key must not require a restart" (US-MLA-05 AC) is exactly the
 * behaviour a mock would assume rather than prove.
 *
 * Every `.pem` written below is a genuine RSA public key, not a placeholder
 * string - `reload()` now runs each file through `crypto.createPublicKey`
 * (qa-review-findings.md F-06), so a fixture that was never real cryptography
 * would report `unavailable` and every "found" assertion below would never
 * have been exercised as written.
 */

const RSA_MODULUS_LENGTH = 2048;

const genPem = (): string =>
  generateKeyPairSync('rsa', { modulusLength: RSA_MODULUS_LENGTH }).publicKey.export({ type: 'spki', format: 'pem' }).toString();

const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });

const POLL_INTERVAL_MS = 20;
const WAIT_TIMEOUT_MS = 2000;
/** Long enough that no test below not specifically exercising the retry ever sees a tick fire. */
const NO_RETRY_EXPECTED_INTERVAL_MS = 5000;
/** Short enough that the watch-retry tests below settle well inside WAIT_TIMEOUT_MS. */
const FAST_WATCH_RETRY_INTERVAL_MS = 20;
/** Short enough that the hot-reload tests below settle well inside WAIT_TIMEOUT_MS, for tests not specifically exercising debounce coalescing itself. */
const FAST_RELOAD_DEBOUNCE_MS = 20;
/** Long enough that a test can write several files "in quick succession" (well inside this window) and still observe them coalesce into one reload. */
const SLOW_RELOAD_DEBOUNCE_MS = 200;

const waitFor = async (predicate: () => boolean): Promise<void> => {
  const deadline = Date.now() + WAIT_TIMEOUT_MS;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }
};

const countReloads = (logger: jest.Mocked<Logger>): number =>
  logger.debug.mock.calls.filter((call) => typeof call[0] === 'string' && call[0].includes('reloaded')).length;

describe('FilePublicKeyStoreClient (US-MLA-05: "configurable... does not require a restart")', () => {
  let dir: string;
  let store: FilePublicKeyStoreClient | undefined;

  beforeEach(() => {
    dir = mkdtempSync(path.join(tmpdir(), 'cch-mla-keystore-'));
  });

  afterEach(() => {
    store?.close();
    store = undefined;
    rmSync(dir, { recursive: true, force: true });
  });

  it('loads every <dfspId>.pem file present at construction', () => {
    const mwkPem = genPem();
    const zmwPem = genPem();
    writeFileSync(path.join(dir, 'test-mwk-dfsp.pem'), mwkPem);
    writeFileSync(path.join(dir, 'test-zmw-dfsp.pem'), zmwPem);

    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);

    expect(store.getKey('test-mwk-dfsp')).toEqual({ outcome: 'found', publicKeyPem: mwkPem });
    expect(store.getKey('test-zmw-dfsp')).toEqual({ outcome: 'found', publicKeyPem: zmwPem });
  });

  it('reports not-found for a DFSP with no registered key - distinct from a broken store', () => {
    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);

    expect(store.getKey('unregistered-dfsp')).toEqual({ outcome: 'not-found' });
  });

  it('ignores non-.pem files in the directory', () => {
    writeFileSync(path.join(dir, 'README.md'), 'not a key');
    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);

    expect(store.getKey('README')).toEqual({ outcome: 'not-found' });
  });

  it('reports unavailable, for every DFSP, when the directory does not exist - a key-source outage, not a per-DFSP not-found (the distinction US-MLA-05 requires)', () => {
    const logger = buildLogger();
    store = new FilePublicKeyStoreClient(path.join(dir, 'does-not-exist'), logger, NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);

    expect(store.getKey('any-dfsp')).toEqual({ outcome: 'unavailable', reason: expect.any(String) });
    expect(logger.error).toHaveBeenCalled();
  });

  it('adding a key after construction is picked up without a restart, via the directory watch', async () => {
    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);
    expect(store.getKey('late-dfsp')).toEqual({ outcome: 'not-found' });

    const latePem = genPem();
    writeFileSync(path.join(dir, 'late-dfsp.pem'), latePem);

    await waitFor(() => store?.getKey('late-dfsp').outcome === 'found');
    expect(store.getKey('late-dfsp')).toEqual({ outcome: 'found', publicKeyPem: latePem });
  });

  it('close() stops the directory watch cleanly and can be called without a subsequent getKey', () => {
    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);
    expect(() => store?.close()).not.toThrow();
  });

  describe('isLoaded (qa-review-findings.md F-01, composition-root readiness only - not part of the PublicKeyStore port)', () => {
    it('reports true once the directory loads successfully, even with zero keys in it', () => {
      store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);
      expect(store.isLoaded()).toBe(true);
    });

    it('reports false when the directory does not exist - the same outage getKey already reports as unavailable', () => {
      store = new FilePublicKeyStoreClient(
        path.join(dir, 'does-not-exist'),
        buildLogger(),
        NO_RETRY_EXPECTED_INTERVAL_MS,
        FAST_RELOAD_DEBOUNCE_MS,
      );
      expect(store.isLoaded()).toBe(false);
    });

    it('stays true across a content-only reload (adding a key) - only a reload failure ever flips it, not a reload at all', async () => {
      store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);
      writeFileSync(path.join(dir, 'late-dfsp.pem'), genPem());

      await waitFor(() => store?.getKey('late-dfsp').outcome === 'found');
      expect(store.isLoaded()).toBe(true);
    });
  });

  describe('watch retry (qa-review-findings.md F-01 follow-on - live verification against the real client found that a directory missing at boot never recovered: fs.watch throws once and is never retried)', () => {
    it('retries attaching the watch until the directory exists, then loads keys already placed in it - self-healing without a restart', async () => {
      const missingDir = path.join(dir, 'appears-later');
      store = new FilePublicKeyStoreClient(missingDir, buildLogger(), FAST_WATCH_RETRY_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);
      expect(store.getKey('late-dfsp')).toEqual({ outcome: 'unavailable', reason: expect.any(String) });

      mkdirSync(missingDir);
      const latePem = genPem();
      writeFileSync(path.join(missingDir, 'late-dfsp.pem'), latePem);

      await waitFor(() => store?.getKey('late-dfsp').outcome === 'found');
      expect(store.getKey('late-dfsp')).toEqual({ outcome: 'found', publicKeyPem: latePem });
      expect(store.isLoaded()).toBe(true);
    });

    it('keeps watching for further changes once a retried attach succeeds - the directory watch itself, not just the one recovery reload', async () => {
      const missingDir = path.join(dir, 'appears-later-then-changes');
      store = new FilePublicKeyStoreClient(missingDir, buildLogger(), FAST_WATCH_RETRY_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);

      mkdirSync(missingDir);
      await waitFor(() => store?.isLoaded() === true);

      const freshPem = genPem();
      writeFileSync(path.join(missingDir, 'fresh-dfsp.pem'), freshPem);

      await waitFor(() => store?.getKey('fresh-dfsp').outcome === 'found');
      expect(store.getKey('fresh-dfsp')).toEqual({ outcome: 'found', publicKeyPem: freshPem });
    });

    it('close() cancels the retry loop - a directory created after close is never picked up by the closed instance', async () => {
      const missingDir = path.join(dir, 'appears-after-close');
      const closedStore = new FilePublicKeyStoreClient(missingDir, buildLogger(), FAST_WATCH_RETRY_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);
      closedStore.close();

      mkdirSync(missingDir);
      writeFileSync(path.join(missingDir, 'too-late-dfsp.pem'), genPem());
      // Long enough for several retry ticks to have fired, had close() not cancelled them.
      await new Promise((resolve) => setTimeout(resolve, FAST_WATCH_RETRY_INTERVAL_MS * 10));

      expect(closedStore.isLoaded()).toBe(false);
      expect(closedStore.getKey('too-late-dfsp').outcome).toBe('unavailable');
    });
  });

  describe('safe hot reload (qa-review-findings.md F-06: a routine key rotation must not become a permanent invalid-signature/not-found)', () => {
    it('debounces a burst of watch events into a single reload, once the writes settle', async () => {
      const logger = buildLogger();
      store = new FilePublicKeyStoreClient(dir, logger, NO_RETRY_EXPECTED_INTERVAL_MS, SLOW_RELOAD_DEBOUNCE_MS);
      expect(countReloads(logger)).toBe(1); // the construction-time load

      const pems = [genPem(), genPem(), genPem()];
      writeFileSync(path.join(dir, 'dfsp-a.pem'), pems[0] as string);
      writeFileSync(path.join(dir, 'dfsp-b.pem'), pems[1] as string);
      writeFileSync(path.join(dir, 'dfsp-c.pem'), pems[2] as string);

      await waitFor(
        () =>
          store?.getKey('dfsp-a').outcome === 'found' &&
          store?.getKey('dfsp-b').outcome === 'found' &&
          store?.getKey('dfsp-c').outcome === 'found',
      );
      // One coalesced reload picked up all three files, not one reload per file.
      expect(countReloads(logger)).toBe(2);
    });

    it('rejects a truncated PEM mid-rotation as unavailable, keeping the previous key, then recovers once the write completes', async () => {
      const logger = buildLogger();
      const originalPem = genPem();
      writeFileSync(path.join(dir, 'test-dfsp.pem'), originalPem);
      store = new FilePublicKeyStoreClient(dir, logger, NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);
      expect(store.getKey('test-dfsp')).toEqual({ outcome: 'found', publicKeyPem: originalPem });

      // Simulate the mid-write state of a rotation: the old bytes truncated, not yet the new key's full content.
      writeFileSync(path.join(dir, 'test-dfsp.pem'), originalPem.slice(0, Math.floor(originalPem.length / 2)));

      await waitFor(() => store?.getKey('test-dfsp').outcome === 'unavailable');
      expect(store.getKey('test-dfsp')).toEqual({ outcome: 'unavailable', reason: expect.stringContaining('test-dfsp.pem') });
      expect(store.isLoaded()).toBe(false);

      const rotatedPem = genPem();
      writeFileSync(path.join(dir, 'test-dfsp.pem'), rotatedPem);

      await waitFor(() => store?.getKey('test-dfsp').outcome === 'found');
      expect(store.getKey('test-dfsp')).toEqual({ outcome: 'found', publicKeyPem: rotatedPem });
      expect(store.isLoaded()).toBe(true);
    });

    it('reports unavailable with the offending filename when a file is not a PEM at all, without disturbing other DFSPs once it is removed', async () => {
      const logger = buildLogger();
      const goodPem = genPem();
      writeFileSync(path.join(dir, 'good-dfsp.pem'), goodPem);
      store = new FilePublicKeyStoreClient(dir, logger, NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);
      expect(store.getKey('good-dfsp')).toEqual({ outcome: 'found', publicKeyPem: goodPem });

      writeFileSync(path.join(dir, 'garbage-dfsp.pem'), 'this is not a key at all');

      await waitFor(() => store?.getKey('good-dfsp').outcome === 'unavailable');
      expect(store.getKey('garbage-dfsp')).toEqual({ outcome: 'unavailable', reason: expect.stringContaining('garbage-dfsp.pem') });

      unlinkSync(path.join(dir, 'garbage-dfsp.pem'));

      await waitFor(() => store?.getKey('good-dfsp').outcome === 'found');
      expect(store.getKey('good-dfsp')).toEqual({ outcome: 'found', publicKeyPem: goodPem });
    });

    it('close() cancels a debounced reload still pending from a just-fired watch event', async () => {
      const logger = buildLogger();
      store = new FilePublicKeyStoreClient(dir, logger, NO_RETRY_EXPECTED_INTERVAL_MS, SLOW_RELOAD_DEBOUNCE_MS);
      const reloadsBeforeWrite = countReloads(logger);

      writeFileSync(path.join(dir, 'never-loaded.pem'), genPem());
      // Give fs.watch a chance to fire and arm the debounce timer, then close well before SLOW_RELOAD_DEBOUNCE_MS elapses.
      await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
      store.close();

      await new Promise((resolve) => setTimeout(resolve, SLOW_RELOAD_DEBOUNCE_MS * 2));
      expect(countReloads(logger)).toBe(reloadsBeforeWrite);
      expect(store.getKey('never-loaded')).toEqual({ outcome: 'not-found' });
    });

    it('accepts a genuine key removal immediately, but warns so an operator can tell it apart from an attack', async () => {
      const logger = buildLogger();
      const stayingPem = genPem();
      writeFileSync(path.join(dir, 'staying-dfsp.pem'), stayingPem);
      writeFileSync(path.join(dir, 'leaving-dfsp.pem'), genPem());
      store = new FilePublicKeyStoreClient(dir, logger, NO_RETRY_EXPECTED_INTERVAL_MS, FAST_RELOAD_DEBOUNCE_MS);
      expect(store.getKey('leaving-dfsp').outcome).toBe('found');

      unlinkSync(path.join(dir, 'leaving-dfsp.pem'));

      await waitFor(() => store?.getKey('leaving-dfsp').outcome === 'not-found');
      expect(store.getKey('staying-dfsp')).toEqual({ outcome: 'found', publicKeyPem: stayingPem });
      expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('leaving-dfsp'), expect.anything());
    });
  });
});
