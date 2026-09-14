// SPDX-License-Identifier: Apache-2.0
import { readFileSync } from 'node:fs';
import type { Logger } from '../interfaces/logger.interface';
import type { PiiSecretLookupResult, PiiSecretStore } from '../interfaces/pii.interface';

/**
 * The `PiiSecretStore` port's only implementation
 * Backed by a single mounted file, read once at construction and held in memory
 */
export class FilePiiSecretClient implements PiiSecretStore {
  private readonly result: PiiSecretLookupResult;

  constructor(filePath: string, logger: Logger) {
    try {
      const secret = readFileSync(filePath);
      logger.debug(`PII secret loaded from ${filePath}`, { serviceOperation: 'pii' });
      this.result = { outcome: 'available', secret };
    } catch (err) {
      const reason = err instanceof Error ? err.message : String(err);
      logger.error(`PII secret failed to load from ${filePath}`, err, { serviceOperation: 'pii' });
      this.result = { outcome: 'unavailable', reason };
    }
  }

  getSecret(): PiiSecretLookupResult {
    return this.result;
  }
}
