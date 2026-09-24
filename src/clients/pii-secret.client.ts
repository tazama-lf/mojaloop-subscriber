// SPDX-License-Identifier: Apache-2.0
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import type { Logger } from '../interfaces/logger.interface';
import type { PiiSecretLookupResult, PiiSecretStore } from '../interfaces/pii.interface';

/** Below this, an HMAC key is guessable by brute force rather than a real secret - matches the harness generator's own 32-byte output. */
export const MIN_SECRET_BYTES = 32;

const FINGERPRINT_LENGTH = 8;

/** An unkeyed HMAC is a fixed, public function, so an unrecognized secret must never silently become an empty key. */
const fingerprint = (secret: Buffer): string => createHash('sha256').update(secret).digest('hex').slice(0, FINGERPRINT_LENGTH);

const WHITESPACE_BYTES = new Set([0x09, 0x0a, 0x0d, 0x20]); // \t \n \r space
const NOT_WHITESPACE = -1; // never a member of WHITESPACE_BYTES, used as the out-of-range sentinel

/** Byte-level, never a UTF-8 round trip - a random binary secret is not guaranteed to be valid UTF-8, and decoding/re-encoding one would corrupt it. */
const trimWhitespaceBytes = (buf: Buffer): Buffer => {
  let start = 0;
  let end = buf.byteLength;
  while (start < end && WHITESPACE_BYTES.has(buf.at(start) ?? NOT_WHITESPACE)) start += 1;
  while (end > start && WHITESPACE_BYTES.has(buf.at(end - 1) ?? NOT_WHITESPACE)) end -= 1;
  return buf.subarray(start, end);
};

/**
 * The `PiiSecretStore` port's only implementation
 * Backed by a single mounted file, read once at construction and held in memory.
 * An unreadable or invalid secret has no in-process retry path, so it is fatal at boot rather than a runtime state.
 */
export class FilePiiSecretClient implements PiiSecretStore {
  private readonly result: PiiSecretLookupResult;

  constructor(filePath: string, logger: Logger) {
    let secret: Buffer;
    try {
      secret = readFileSync(filePath);
    } catch (err) {
      logger.error(`PII secret failed to load from ${filePath}`, err, { serviceOperation: 'pii' });
      throw err;
    }

    // Raw bytes, trimmed of surrounding whitespace - a Kubernetes Secret volume mount and this
    // repo's own generator both write raw bytes; trimming only ever helps the case of a
    // human-typed or YAML-block-scalar secret picking up a trailing newline.
    const trimmed = trimWhitespaceBytes(secret);
    if (trimmed.byteLength < MIN_SECRET_BYTES) {
      const err = new Error(
        `PII secret at ${filePath} is ${String(trimmed.byteLength)} bytes, below the required minimum of ${String(MIN_SECRET_BYTES)}`,
      );
      logger.error(err.message, err, { serviceOperation: 'pii' });
      throw err;
    }

    logger.debug(`PII secret loaded from ${filePath} (fingerprint ${fingerprint(trimmed)})`, { serviceOperation: 'pii' });
    this.result = { outcome: 'available', secret: trimmed };
  }

  getSecret(): PiiSecretLookupResult {
    return this.result;
  }
}
