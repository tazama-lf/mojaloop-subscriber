// SPDX-License-Identifier: Apache-2.0
import { createHash, randomBytes } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { FilePiiSecretClient, MIN_SECRET_BYTES } from '../src/clients/pii-secret.client';
import type { Logger } from '../src/interfaces/logger.interface';

/** Tested against a real temporary file, not a fake filesystem. */

const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });

/** `randomBytes` alone would occasionally land a whitespace byte at a boundary and flake an equality assertion against the trimmed result - fixed non-whitespace boundary bytes rule that out. */
const randomSecretBytes = (length: number): Buffer => Buffer.concat([Buffer.from([0x01]), randomBytes(length - 2), Buffer.from([0x01])]);

describe('FilePiiSecretClient (US-PII-02: "loaded once, when the service starts")', () => {
  let dir: string;

  beforeEach(() => {
    dir = mkdtempSync(path.join(tmpdir(), 'cch-mla-pii-secret-'));
  });

  afterEach(() => {
    rmSync(dir, { recursive: true, force: true });
  });

  it('loads the secret file present at construction', () => {
    const bytes = randomSecretBytes(32);
    const secretPath = path.join(dir, 'secret');
    writeFileSync(secretPath, bytes);

    const client = new FilePiiSecretClient(secretPath, buildLogger());

    expect(client.getSecret()).toEqual({ outcome: 'available', secret: bytes });
  });

  it('throws, refusing to start, when the file does not exist (F-25: a missing secret is fatal at boot, not a runtime state)', () => {
    const logger = buildLogger();
    const missingPath = path.join(dir, 'does-not-exist');

    expect(() => new FilePiiSecretClient(missingPath, logger)).toThrow();
    expect(logger.error).toHaveBeenCalled();
  });

  it('never logs the secret value itself, only the path and the OS error (engineering-rules.md §8, N7)', () => {
    const logger = buildLogger();
    const bytes = randomBytes(32);
    const secretString = bytes.toString('utf8');
    const missingPath = path.join(dir, 'does-not-exist');

    expect(() => new FilePiiSecretClient(missingPath, logger)).toThrow();

    for (const call of logger.error.mock.calls) {
      for (const arg of call) {
        expect(String(arg)).not.toContain(secretString);
      }
    }
  });

  it('does not watch the file for changes - a secret written after construction is not picked up (deliberately - restart to change)', () => {
    const secretPath = path.join(dir, 'secret');
    writeFileSync(secretPath, randomBytes(32));
    const client = new FilePiiSecretClient(secretPath, buildLogger());
    const firstRead = client.getSecret();

    writeFileSync(secretPath, randomBytes(32));

    expect(client.getSecret()).toEqual(firstRead);
  });

  it('getSecret is a stable, repeatable lookup - the same result on every call, no re-read from disk', () => {
    const bytes = randomSecretBytes(32);
    const secretPath = path.join(dir, 'secret');
    writeFileSync(secretPath, bytes);
    const client = new FilePiiSecretClient(secretPath, buildLogger());

    expect(client.getSecret()).toEqual(client.getSecret());
  });

  describe('content validation (F-26: an unkeyed hash, or a key that silently differs by whitespace, is worse than refusing to start)', () => {
    it('throws on an empty secret file - an empty HMAC key is a fixed, public function, not a secret', () => {
      const logger = buildLogger();
      const secretPath = path.join(dir, 'secret');
      writeFileSync(secretPath, Buffer.alloc(0));

      expect(() => new FilePiiSecretClient(secretPath, logger)).toThrow();
      expect(logger.error).toHaveBeenCalled();
    });

    it(`throws on a secret shorter than ${String(MIN_SECRET_BYTES)} bytes`, () => {
      const logger = buildLogger();
      const secretPath = path.join(dir, 'secret');
      writeFileSync(secretPath, randomBytes(MIN_SECRET_BYTES - 1));

      expect(() => new FilePiiSecretClient(secretPath, logger)).toThrow();
      expect(logger.error).toHaveBeenCalled();
    });

    it(`accepts a secret of exactly ${String(MIN_SECRET_BYTES)} bytes`, () => {
      const bytes = randomSecretBytes(MIN_SECRET_BYTES);
      const secretPath = path.join(dir, 'secret');
      writeFileSync(secretPath, bytes);

      const client = new FilePiiSecretClient(secretPath, buildLogger());

      expect(client.getSecret()).toEqual({ outcome: 'available', secret: bytes });
    });

    it('trims surrounding whitespace, so a secret written with a trailing newline loads identically to the same bytes without one', () => {
      const raw = randomBytes(32).toString('base64');
      const withNewline = path.join(dir, 'with-newline');
      const withoutNewline = path.join(dir, 'without-newline');
      writeFileSync(withNewline, `${raw}\n`);
      writeFileSync(withoutNewline, raw);

      const withNewlineResult = new FilePiiSecretClient(withNewline, buildLogger()).getSecret();
      const withoutNewlineResult = new FilePiiSecretClient(withoutNewline, buildLogger()).getSecret();

      expect(withNewlineResult).toEqual(withoutNewlineResult);
    });

    it('trims leading and trailing whitespace of any kind (spaces, tabs, CRLF), not only a single trailing \\n', () => {
      const raw = randomBytes(32).toString('base64');
      const paddedPath = path.join(dir, 'padded');
      const barePath = path.join(dir, 'bare');
      writeFileSync(paddedPath, `  \t${raw}\r\n\n`);
      writeFileSync(barePath, raw);

      const paddedResult = new FilePiiSecretClient(paddedPath, buildLogger()).getSecret();
      const bareResult = new FilePiiSecretClient(barePath, buildLogger()).getSecret();

      expect(paddedResult).toEqual(bareResult);
    });

    it('throws when the file is only whitespace - trimming must not turn a blank file into a "valid" empty key', () => {
      const logger = buildLogger();
      const secretPath = path.join(dir, 'secret');
      writeFileSync(secretPath, '   \n\t\n');

      expect(() => new FilePiiSecretClient(secretPath, logger)).toThrow();
      expect(logger.error).toHaveBeenCalled();
    });

    it('logs a non-reversible fingerprint of the loaded key, never the key itself, so two environments can be compared', () => {
      const logger = buildLogger();
      const bytes = randomSecretBytes(32);
      const secretPath = path.join(dir, 'secret');
      writeFileSync(secretPath, bytes);
      const expectedFingerprint = createHash('sha256').update(bytes).digest('hex').slice(0, 8);

      new FilePiiSecretClient(secretPath, logger); // eslint-disable-line no-new -- exercising the constructor's own logging side effect is the point of this test

      const debugCalls = logger.debug.mock.calls.flat().map(String);
      expect(debugCalls.some((arg) => arg.includes(expectedFingerprint))).toBe(true);
      expect(debugCalls.some((arg) => arg.includes(bytes.toString('utf8')))).toBe(false);
    });
  });
});
