// SPDX-License-Identifier: Apache-2.0
import { createPublicKey } from 'node:crypto';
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
  private watcher: FSWatcher | undefined;
  private watchRetryTimer: ReturnType<typeof setInterval> | undefined;
  /** A burst from a multi-file rotation is coalesced into a single `reload()` after `reloadDebounceMs` passes with no further `fs.watch` event. */
  private reloadDebounceTimer: ReturnType<typeof setTimeout> | undefined;

  constructor(
    private readonly directory: string,
    private readonly logger: Logger,
    private readonly watchRetryIntervalMs: number,
    private readonly reloadDebounceMs: number,
  ) {
    this.reload();
    this.attachWatch();
  }

  /**
   * `fs.watch` throws synchronously when `directory` does not exist yet - a real condition if the
   * key volume mounts after this process starts. Retries the attach on an interval until it
   * succeeds, then reloads immediately, since keys may already exist by the time it attaches.
   */
  private attachWatch(): void {
    try {
      this.watcher = watch(this.directory, { persistent: false }, () => {
        this.scheduleReload();
      });
      if (this.watchRetryTimer !== undefined) {
        clearInterval(this.watchRetryTimer);
        this.watchRetryTimer = undefined;
        this.reload();
      }
    } catch (err) {
      this.logger.warn(`Public-key directory watch failed for ${this.directory}: ${String(err)}`, { serviceOperation: 'jws' });
      this.watchRetryTimer ??= setInterval(() => {
        this.attachWatch();
      }, this.watchRetryIntervalMs);
    }
  }

  /** Debounced entry point for `fs.watch` events - see the field comment on `reloadDebounceTimer`. */
  private scheduleReload(): void {
    if (this.reloadDebounceTimer !== undefined) {
      clearTimeout(this.reloadDebounceTimer);
    }
    this.reloadDebounceTimer = setTimeout(() => {
      this.reloadDebounceTimer = undefined;
      this.reload();
    }, this.reloadDebounceMs);
  }

  private reload(): void {
    const previous = this.keys;
    try {
      const files = readdirSync(this.directory).filter((f) => f.endsWith(PEM_EXTENSION));
      const next = new Map<string, string>();
      for (const file of files) {
        const dfspId = file.slice(FILENAME_START, -PEM_EXTENSION.length);
        const pem = readFileSync(path.join(this.directory, file), 'utf8');
        // Reject a truncated/malformed PEM before it replaces the map - a mid-rotation partial
        // write must not become a key `crypto.verify` throws on for every future signature.
        try {
          createPublicKey(pem);
        } catch (err) {
          throw new Error(`"${file}" is not a valid PEM public key: ${err instanceof Error ? err.message : String(err)}`);
        }
        next.set(dfspId, pem);
      }
      this.warnOnKeyRemoval(previous, next);
      this.keys = next;
      this.loadError = undefined;
      this.logger.debug(`Public-key store reloaded: ${String(next.size)} key(s) from ${this.directory}`, { serviceOperation: 'jws' });
    } catch (err) {
      this.loadError = err instanceof Error ? err.message : String(err);
      this.logger.error(`Public-key store failed to load from ${this.directory}`, err, { serviceOperation: 'jws' });
    }
  }

  /** A removal is accepted immediately (no grace period), but logged at `warn` so a resulting burst of signature failures can be correlated with it rather than read as an attack. */
  private warnOnKeyRemoval(previous: ReadonlyMap<string, string>, next: ReadonlyMap<string, string>): void {
    for (const dfspId of previous.keys()) {
      if (!next.has(dfspId)) {
        this.logger.warn(`Public key for DFSP "${dfspId}" is no longer present in ${this.directory}`, { serviceOperation: 'jws' });
      }
    }
  }

  /** `unavailable` is checked before the map lookup, unconditionally - a broken store must report the same outcome for every DFSP. */
  getKey(dfspId: string): PublicKeyLookupResult {
    if (this.loadError !== undefined) {
      return { outcome: 'unavailable', reason: this.loadError };
    }
    const publicKeyPem = this.keys.get(dfspId);
    return publicKeyPem === undefined ? { outcome: 'not-found' } : { outcome: 'found', publicKeyPem };
  }

  /** Not part of the `PublicKeyStore` port - a composition-root-only readiness query; JWS verification only needs `getKey`, never whether the store is loaded. */
  isLoaded(): boolean {
    return this.loadError === undefined;
  }

  close(): void {
    if (this.watchRetryTimer !== undefined) {
      clearInterval(this.watchRetryTimer);
      this.watchRetryTimer = undefined;
    }
    if (this.reloadDebounceTimer !== undefined) {
      clearTimeout(this.reloadDebounceTimer);
      this.reloadDebounceTimer = undefined;
    }
    this.watcher?.close();
  }
}
