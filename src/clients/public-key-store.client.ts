// SPDX-License-Identifier: Apache-2.0
import { readdirSync, readFileSync, watch, type FSWatcher } from 'node:fs';
import path from 'node:path';
import type { PublicKeyLookupResult, PublicKeyStore } from '../interfaces/jws.interface';
import type { Logger } from '../interfaces/logger.interface';

const PEM_EXTENSION = '.pem';
const FILENAME_START = 0;

/**
 * The `PublicKeyStore` port's only implementation (US-MLA-05; core-knowledge.md
 * §3.3, engineering-rules.md §2.3 - one interface, one implementation, one
 * fake, no factory). Backed by a directory of `<dfspId>.pem` files, held in
 * memory so `getKey` is a synchronous map lookup on the hot path (the
 * ≤200ms p95 budget, core-knowledge.md §11) - never a per-event disk read.
 *
 * **"Adding a DFSP key must not require a restart"** (US-MLA-05 AC;
 * engineering-rules.md §8) is met with `fs.watch` on the directory, not a
 * polling loop: any change (add, replace, remove a `.pem` file) triggers a
 * full reload. A reload failure (directory deleted out from under a running
 * process, permissions revoked) does not clear the last-known-good key set -
 * it only starts reporting `unavailable`, which is the distinguishing signal
 * this store exists to produce (see `getKey`'s doc comment). N6
 * (engineering-rules.md §1): the directory path is configuration
 * (`config.interface.ts`'s `jws.publicKeyDir`), never hardcoded here.
 */
export class FilePublicKeyStoreClient implements PublicKeyStore {
  private keys = new Map<string, string>();
  private loadError: string | undefined;
  private readonly watcher: FSWatcher | undefined;

  constructor(
    private readonly directory: string,
    private readonly logger: Logger,
  ) {
    this.reload();
    try {
      // `persistent: false` - a key-store watch must never be the reason the
      // process fails to exit on SIGTERM (index.ts's shutdown path holds no
      // reference to this watcher to close explicitly).
      this.watcher = watch(this.directory, { persistent: false }, () => {
        this.reload();
      });
    } catch (err) {
      // The directory not existing yet at startup is already captured by
      // `reload()`'s own try/catch as `loadError` - this only covers `watch`
      // itself throwing (e.g. the path exists but is a file, not a
      // directory). Either way `getKey` already reports `unavailable`;
      // logging here is for the operator, not for correctness.
      this.logger.warn(`Public-key directory watch failed for ${this.directory}: ${String(err)}`, { serviceOperation: 'jws' });
    }
  }

  private reload(): void {
    try {
      const files = readdirSync(this.directory).filter((f) => f.endsWith(PEM_EXTENSION));
      const next = new Map<string, string>();
      for (const file of files) {
        const dfspId = file.slice(FILENAME_START, -PEM_EXTENSION.length);
        next.set(dfspId, readFileSync(path.join(this.directory, file), 'utf8'));
      }
      this.keys = next;
      this.loadError = undefined;
      this.logger.debug(`Public-key store reloaded: ${String(next.size)} key(s) from ${this.directory}`, { serviceOperation: 'jws' });
    } catch (err) {
      // Deliberately does not clear `this.keys` - see the class comment.
      // `getKey` checks `loadError` first regardless, so a stale key set is
      // never served silently; it is simply not consulted while broken.
      this.loadError = err instanceof Error ? err.message : String(err);
      this.logger.error(`Public-key store failed to load from ${this.directory}`, err, { serviceOperation: 'jws' });
    }
  }

  /**
   * `unavailable` is checked before the map lookup, unconditionally - a
   * broken store must report the same outcome for *every* DFSP, not just the
   * ones it happened to have cached before breaking. That is what makes a
   * key-source outage distinguishable from "every event suddenly has an
   * invalid signature" (US-MLA-05's own named failure mode): the two would
   * otherwise be identical to a caller checking `not-found` alone.
   */
  getKey(dfspId: string): PublicKeyLookupResult {
    if (this.loadError !== undefined) {
      return { outcome: 'unavailable', reason: this.loadError };
    }
    const publicKeyPem = this.keys.get(dfspId);
    return publicKeyPem === undefined ? { outcome: 'not-found' } : { outcome: 'found', publicKeyPem };
  }

  /** Closes the directory watch. Not part of the `PublicKeyStore` port - a lifecycle concern, called only from `index.ts`'s shutdown path. */
  close(): void {
    this.watcher?.close();
  }
}
