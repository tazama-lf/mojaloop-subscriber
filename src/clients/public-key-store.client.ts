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
  /**
   * `fs.watch` fires on every filesystem event, including the first write of
   * a file still being written. A burst from a multi-file rotation (or one
   * large `cp`) is coalesced into a single `reload()` that runs only after
   * `reloadDebounceMs` has passed with no further event (qa-review-findings.md
   * F-06) - the initial load in the constructor, and the one-off catch-up
   * reload right after a watch attach finally succeeds, both stay immediate:
   * neither is racing a write in progress.
   */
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
   * `fs.watch` throws synchronously - typically `ENOENT` - when `directory`
   * does not exist yet, a real condition if the key volume mounts after this
   * process has already started. A failed attach used to be permanent: with
   * no watch ever attached, nothing ever calls `reload()` again, so a park
   * that begins from "directory missing at boot" reprobed forever with no
   * way to self-heal short of a restart (qa-review-findings.md F-01
   * follow-on, found during that finding's live verification). This retries
   * the attach on an interval until it succeeds, then reloads immediately -
   * the directory may already have keys in it by the time the watch
   * finally attaches, and those keys should not wait for the next
   * filesystem event to be picked up.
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

  /**
   * Debounced entry point for `fs.watch` events - see the field comment on
   * `reloadDebounceTimer`.
   */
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
        // Reject a truncated or otherwise malformed PEM *before* it can
        // replace the map - a mid-rotation partial write must not become a
        // key that `crypto.verify` would throw on for every future
        // signature from this DFSP (qa-review-findings.md F-06). Thrown
        // below to abort this whole reload the same way an unreadable
        // directory already does: `this.keys` is left untouched and
        // `loadError` reports the outage - transient (retried on the next
        // filesystem event or watch-retry tick), not a permanent
        // per-signature rejection.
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

  /**
   * A DFSP present before this reload and absent after it is either a
   * genuine de-registration or the tail end of a rotation that removed the
   * old file before the new one had landed (transient - if it is the
   * latter, the very next watch event's reload will have it again). Either
   * way the removal itself is accepted immediately (a de-registration must
   * be possible without a grace period), but logged at `warn` so a burst of
   * "no registered public key for DFSP" signature failures right after can
   * be correlated with a key removal instead of read as an attack.
   */
  private warnOnKeyRemoval(previous: ReadonlyMap<string, string>, next: ReadonlyMap<string, string>): void {
    for (const dfspId of previous.keys()) {
      if (!next.has(dfspId)) {
        this.logger.warn(`Public key for DFSP "${dfspId}" is no longer present in ${this.directory}`, { serviceOperation: 'jws' });
      }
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
