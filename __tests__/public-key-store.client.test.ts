// SPDX-License-Identifier: Apache-2.0
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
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
 */

const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });

const POLL_INTERVAL_MS = 20;
const WAIT_TIMEOUT_MS = 2000;
/** Long enough that no test below not specifically exercising the retry ever sees a tick fire. */
const NO_RETRY_EXPECTED_INTERVAL_MS = 5000;
/** Short enough that the watch-retry tests below settle well inside WAIT_TIMEOUT_MS. */
const FAST_WATCH_RETRY_INTERVAL_MS = 20;

const waitFor = async (predicate: () => boolean): Promise<void> => {
  const deadline = Date.now() + WAIT_TIMEOUT_MS;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }
};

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
    writeFileSync(path.join(dir, 'test-mwk-dfsp.pem'), '-----BEGIN PUBLIC KEY-----\nabc\n-----END PUBLIC KEY-----\n');
    writeFileSync(path.join(dir, 'test-zmw-dfsp.pem'), '-----BEGIN PUBLIC KEY-----\nxyz\n-----END PUBLIC KEY-----\n');

    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS);

    expect(store.getKey('test-mwk-dfsp')).toEqual({ outcome: 'found', publicKeyPem: expect.stringContaining('abc') });
    expect(store.getKey('test-zmw-dfsp')).toEqual({ outcome: 'found', publicKeyPem: expect.stringContaining('xyz') });
  });

  it('reports not-found for a DFSP with no registered key - distinct from a broken store', () => {
    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS);

    expect(store.getKey('unregistered-dfsp')).toEqual({ outcome: 'not-found' });
  });

  it('ignores non-.pem files in the directory', () => {
    writeFileSync(path.join(dir, 'README.md'), 'not a key');
    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS);

    expect(store.getKey('README')).toEqual({ outcome: 'not-found' });
  });

  it('reports unavailable, for every DFSP, when the directory does not exist - a key-source outage, not a per-DFSP not-found (the distinction US-MLA-05 requires)', () => {
    const logger = buildLogger();
    store = new FilePublicKeyStoreClient(path.join(dir, 'does-not-exist'), logger, NO_RETRY_EXPECTED_INTERVAL_MS);

    expect(store.getKey('any-dfsp')).toEqual({ outcome: 'unavailable', reason: expect.any(String) });
    expect(logger.error).toHaveBeenCalled();
  });

  it('adding a key after construction is picked up without a restart, via the directory watch', async () => {
    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS);
    expect(store.getKey('late-dfsp')).toEqual({ outcome: 'not-found' });

    writeFileSync(path.join(dir, 'late-dfsp.pem'), '-----BEGIN PUBLIC KEY-----\nlate\n-----END PUBLIC KEY-----\n');

    await waitFor(() => store?.getKey('late-dfsp').outcome === 'found');
    expect(store.getKey('late-dfsp')).toEqual({ outcome: 'found', publicKeyPem: expect.stringContaining('late') });
  });

  it('close() stops the directory watch cleanly and can be called without a subsequent getKey', () => {
    store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS);
    expect(() => store?.close()).not.toThrow();
  });

  describe('isLoaded (qa-review-findings.md F-01, composition-root readiness only - not part of the PublicKeyStore port)', () => {
    it('reports true once the directory loads successfully, even with zero keys in it', () => {
      store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS);
      expect(store.isLoaded()).toBe(true);
    });

    it('reports false when the directory does not exist - the same outage getKey already reports as unavailable', () => {
      store = new FilePublicKeyStoreClient(path.join(dir, 'does-not-exist'), buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS);
      expect(store.isLoaded()).toBe(false);
    });

    it('stays true across a content-only reload (adding a key) - only a reload failure ever flips it, not a reload at all', async () => {
      store = new FilePublicKeyStoreClient(dir, buildLogger(), NO_RETRY_EXPECTED_INTERVAL_MS);
      writeFileSync(path.join(dir, 'late-dfsp.pem'), '-----BEGIN PUBLIC KEY-----\nlate\n-----END PUBLIC KEY-----\n');

      await waitFor(() => store?.getKey('late-dfsp').outcome === 'found');
      expect(store.isLoaded()).toBe(true);
    });
  });

  describe('watch retry (qa-review-findings.md F-01 follow-on - live verification against the real client found that a directory missing at boot never recovered: fs.watch throws once and is never retried)', () => {
    it('retries attaching the watch until the directory exists, then loads keys already placed in it - self-healing without a restart', async () => {
      const missingDir = path.join(dir, 'appears-later');
      store = new FilePublicKeyStoreClient(missingDir, buildLogger(), FAST_WATCH_RETRY_INTERVAL_MS);
      expect(store.getKey('late-dfsp')).toEqual({ outcome: 'unavailable', reason: expect.any(String) });

      mkdirSync(missingDir);
      writeFileSync(path.join(missingDir, 'late-dfsp.pem'), '-----BEGIN PUBLIC KEY-----\nlate\n-----END PUBLIC KEY-----\n');

      await waitFor(() => store?.getKey('late-dfsp').outcome === 'found');
      expect(store.getKey('late-dfsp')).toEqual({ outcome: 'found', publicKeyPem: expect.stringContaining('late') });
      expect(store.isLoaded()).toBe(true);
    });

    it('keeps watching for further changes once a retried attach succeeds - the directory watch itself, not just the one recovery reload', async () => {
      const missingDir = path.join(dir, 'appears-later-then-changes');
      store = new FilePublicKeyStoreClient(missingDir, buildLogger(), FAST_WATCH_RETRY_INTERVAL_MS);

      mkdirSync(missingDir);
      await waitFor(() => store?.isLoaded() === true);

      writeFileSync(path.join(missingDir, 'fresh-dfsp.pem'), '-----BEGIN PUBLIC KEY-----\nfresh\n-----END PUBLIC KEY-----\n');

      await waitFor(() => store?.getKey('fresh-dfsp').outcome === 'found');
      expect(store.getKey('fresh-dfsp')).toEqual({ outcome: 'found', publicKeyPem: expect.stringContaining('fresh') });
    });

    it('close() cancels the retry loop - a directory created after close is never picked up by the closed instance', async () => {
      const missingDir = path.join(dir, 'appears-after-close');
      const closedStore = new FilePublicKeyStoreClient(missingDir, buildLogger(), FAST_WATCH_RETRY_INTERVAL_MS);
      closedStore.close();

      mkdirSync(missingDir);
      writeFileSync(path.join(missingDir, 'too-late-dfsp.pem'), '-----BEGIN PUBLIC KEY-----\nlate\n-----END PUBLIC KEY-----\n');
      // Long enough for several retry ticks to have fired, had close() not cancelled them.
      await new Promise((resolve) => setTimeout(resolve, FAST_WATCH_RETRY_INTERVAL_MS * 10));

      expect(closedStore.isLoaded()).toBe(false);
      expect(closedStore.getKey('too-late-dfsp').outcome).toBe('unavailable');
    });
  });
});
