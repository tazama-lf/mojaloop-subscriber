// SPDX-License-Identifier: Apache-2.0
import { readFileSync } from 'node:fs';
import type { Logger } from '../interfaces/logger.interface';
import type { PiiSecretLookupResult, PiiSecretStore } from '../interfaces/pii.interface';

/**
 * The `PiiSecretStore` port's only implementation
 * Backed by a single mounted file, read once at construction and held in memory.
 * An unreadable secret has no in-process retry path, so it is fatal at boot rather than a runtime state.
 */
export class FilePiiSecretClient implements PiiSecretStore {
  private readonly result: PiiSecretLookupResult;

  constructor(filePath: string, logger: Logger) {
    try {
      const secret = readFileSync(filePath);
      logger.debug(`PII secret loaded from ${filePath}`, { serviceOperation: 'pii' });
      this.result = { outcome: 'available', secret };
    } catch (err) {
      logger.error(`PII secret failed to load from ${filePath}`, err, { serviceOperation: 'pii' });
      throw err;
    }
  }

  getSecret(): PiiSecretLookupResult {
    return this.result;
  }
}
