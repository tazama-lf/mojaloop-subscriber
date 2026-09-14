// SPDX-License-Identifier: Apache-2.0
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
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

    store = new FilePublicKeyStoreClient(dir, buildLogger());

    expect(store.getKey('test-mwk-dfsp')).toEqual({ outcome: 'found', publicKeyPem: expect.stringContaining('abc') });
    expect(store.getKey('test-zmw-dfsp')).toEqual({ outcome: 'found', publicKeyPem: expect.stringContaining('xyz') });
  });

  it('reports not-found for a DFSP with no registered key - distinct from a broken store', () => {
    store = new FilePublicKeyStoreClient(dir, buildLogger());

    expect(store.getKey('unregistered-dfsp')).toEqual({ outcome: 'not-found' });
  });

  it('ignores non-.pem files in the directory', () => {
    writeFileSync(path.join(dir, 'README.md'), 'not a key');
    store = new FilePublicKeyStoreClient(dir, buildLogger());

    expect(store.getKey('README')).toEqual({ outcome: 'not-found' });
  });

  it('reports unavailable, for every DFSP, when the directory does not exist - a key-source outage, not a per-DFSP not-found (the distinction US-MLA-05 requires)', () => {
    const logger = buildLogger();
    store = new FilePublicKeyStoreClient(path.join(dir, 'does-not-exist'), logger);

    expect(store.getKey('any-dfsp')).toEqual({ outcome: 'unavailable', reason: expect.any(String) });
    expect(logger.error).toHaveBeenCalled();
  });

  it('adding a key after construction is picked up without a restart, via the directory watch', async () => {
    store = new FilePublicKeyStoreClient(dir, buildLogger());
    expect(store.getKey('late-dfsp')).toEqual({ outcome: 'not-found' });

    writeFileSync(path.join(dir, 'late-dfsp.pem'), '-----BEGIN PUBLIC KEY-----\nlate\n-----END PUBLIC KEY-----\n');

    await waitFor(() => store?.getKey('late-dfsp').outcome === 'found');
    expect(store.getKey('late-dfsp')).toEqual({ outcome: 'found', publicKeyPem: expect.stringContaining('late') });
  });

  it('close() stops the directory watch cleanly and can be called without a subsequent getKey', () => {
    store = new FilePublicKeyStoreClient(dir, buildLogger());
    expect(() => store?.close()).not.toThrow();
  });

  describe('isLoaded (qa-review-findings.md F-01, composition-root readiness only - not part of the PublicKeyStore port)', () => {
    it('reports true once the directory loads successfully, even with zero keys in it', () => {
      store = new FilePublicKeyStoreClient(dir, buildLogger());
      expect(store.isLoaded()).toBe(true);
    });

    it('reports false when the directory does not exist - the same outage getKey already reports as unavailable', () => {
      store = new FilePublicKeyStoreClient(path.join(dir, 'does-not-exist'), buildLogger());
      expect(store.isLoaded()).toBe(false);
    });

    it('stays true across a content-only reload (adding a key) - only a reload failure ever flips it, not a reload at all', async () => {
      store = new FilePublicKeyStoreClient(dir, buildLogger());
      writeFileSync(path.join(dir, 'late-dfsp.pem'), '-----BEGIN PUBLIC KEY-----\nlate\n-----END PUBLIC KEY-----\n');

      await waitFor(() => store?.getKey('late-dfsp').outcome === 'found');
      expect(store.isLoaded()).toBe(true);
    });
  });
});
