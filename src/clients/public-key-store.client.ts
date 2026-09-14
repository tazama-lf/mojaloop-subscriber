// SPDX-License-Identifier: Apache-2.0
import { readdirSync, readFileSync, watch, type FSWatcher } from 'node:fs';
import path from 'node:path';
import type { PublicKeyLookupResult, PublicKeyStore } from '../interfaces/jws.interface';
import type { Logger } from '../interfaces/logger.interface';

const PEM_EXTENSION = '.pem';
const FILENAME_START = 0;

/**
 * The `PublicKeyStore` port's only implementation - a directory of PEM files, one per DFSP, named `<dfspId>.pem`.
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
      this.watcher = watch(this.directory, { persistent: false }, () => {
        this.reload();
      });
    } catch (err) {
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
      this.loadError = err instanceof Error ? err.message : String(err);
      this.logger.error(`Public-key store failed to load from ${this.directory}`, err, { serviceOperation: 'jws' });
    }
  }

  /**
   * `unavailable` is checked before the map lookup, unconditionally - a
   * broken store must report the same outcome for *every* DFSP, not just the
   * ones it happened to have cached before breaking.
   */
  getKey(dfspId: string): PublicKeyLookupResult {
    if (this.loadError !== undefined) {
      return { outcome: 'unavailable', reason: this.loadError };
    }
    const publicKeyPem = this.keys.get(dfspId);
    return publicKeyPem === undefined ? { outcome: 'not-found' } : { outcome: 'found', publicKeyPem };
  }

  /** Not part of the `PublicKeyStore` port - a composition-root-only readiness query (qa-review-findings.md F-01), the same status `close()` above already has: `services/jws-verification.service.ts` never needs to know whether the store is loaded, only whether one specific DFSP's key is available (`getKey`). */
  isLoaded(): boolean {
    return this.loadError === undefined;
  }

  close(): void {
    this.watcher?.close();
  }
}
