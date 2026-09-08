// SPDX-License-Identifier: Apache-2.0
import { readFileSync } from 'node:fs';
import type { Logger } from '../interfaces/logger.interface';
import type { PiiSecretLookupResult, PiiSecretStore } from '../interfaces/pii.interface';

/**
 * The `PiiSecretStore` port's only implementation (US-PII-02; core-knowledge.md
 * §4.2). Backed by a single mounted file, read once at construction and held
 * in memory - `getSecret` is a synchronous, no-I/O lookup on the hot path,
 * the same posture as `FilePublicKeyStoreClient`'s map lookup
 * (public-key-store.client.ts).
 *
 * **Deliberately does not watch the file for changes**, unlike the public-key
 * store. US-MLA-05's "must not require a restart" is a JWS-specific AC with
 * no counterpart here - US-PII-02's own AC only ever asks for "loaded once,
 * when the service starts". Rotation strategy (versioning old and new keys,
 * or draining in-flight correlation first) is explicitly undecided
 * (`plan.md` §7.1 #2). Hot-reloading a single active secret ahead of that
 * decision would silently pick "no overlap window at all" as the rotation
 * shape - precisely the option `plan.md` §7.1 recommends against - without
 * anyone having decided it. A restart is the honest, decision-neutral way to
 * rotate until CCH answers; adding a watcher here would be building ahead of
 * an open decision (`CLAUDE.md`'s "External decisions" rule).
 *
 * **A load failure does not throw.** Reads engineering-rules.md §8 ("if a
 * secret fails to load, the service does not report ready") as the specific
 * rule for this case, not §6.1's general Fatal-example table - see
 * `health.service.ts`'s own comment for the fuller reasoning.
 *
 * **The lookup result is computed once, at construction, and held as a
 * single discriminated value** - not two separate optional fields
 * (`secret`/`loadError`) resolved on every `getSecret()` call. Two fields
 * would need a defensive fallback to satisfy the type checker for a case
 * that can never actually occur (both unset at once) - dead code
 * (engineering-rules.md §5). Storing the already-resolved
 * `PiiSecretLookupResult` directly makes `getSecret()` a trivial getter with
 * no branch of its own to get wrong.
 */
export class FilePiiSecretClient implements PiiSecretStore {
  private readonly result: PiiSecretLookupResult;

  constructor(filePath: string, logger: Logger) {
    try {
      const secret = readFileSync(filePath);
      logger.debug(`PII secret loaded from ${filePath}`, { serviceOperation: 'pii' });
      this.result = { outcome: 'available', secret };
    } catch (err) {
      // Never logs the file's content, only its path and the OS error -
      // engineering-rules.md §8: secrets are never logged, even on failure
      // (N7). `err` itself (an ENOENT/EACCES Error) carries no secret bytes.
      // The `: String(err)` arm is defensive - Node's `fs` always throws a
      // genuine `Error`, and forcing a non-`Error` throw here to test it
      // requires mocking `node:fs` itself, which Jest cannot do cleanly for
      // this specific module (`jest.spyOn`/`jest.mock` on the `node:fs`
      // specifier both fail here - a Jest/Node module-registry
      // interaction, not a defect in this class). Same accepted, documented
      // gap as `public-key-store.client.ts`'s identical ternary.
      const reason = err instanceof Error ? err.message : String(err);
      logger.error(`PII secret failed to load from ${filePath}`, err, { serviceOperation: 'pii' });
      this.result = { outcome: 'unavailable', reason };
    }
  }

  getSecret(): PiiSecretLookupResult {
    return this.result;
  }
}
