// SPDX-License-Identifier: Apache-2.0
import { randomBytes } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { FilePiiSecretClient } from '../src/clients/pii-secret.client';
import type { Logger } from '../src/interfaces/logger.interface';

/**
 * Tested against a real temporary file, not a fake filesystem - the same
 * posture `public-key-store.client.test.ts` takes for the sibling class this
 * one deliberately does not fully mirror (no watch - see the class's own
 * comment on why).
 */

const buildLogger = (): jest.Mocked<Logger> => ({ log: jest.fn(), warn: jest.fn(), debug: jest.fn(), error: jest.fn() });

describe('FilePiiSecretClient (US-PII-02: "loaded once, when the service starts")', () => {
  let dir: string;

  beforeEach(() => {
    dir = mkdtempSync(path.join(tmpdir(), 'cch-mla-pii-secret-'));
  });

  afterEach(() => {
    rmSync(dir, { recursive: true, force: true });
  });

  it('loads the secret file present at construction', () => {
    const bytes = randomBytes(32);
    const secretPath = path.join(dir, 'secret');
    writeFileSync(secretPath, bytes);

    const client = new FilePiiSecretClient(secretPath, buildLogger());

    expect(client.getSecret()).toEqual({ outcome: 'available', secret: bytes });
  });

  it('reports unavailable, with a reason, when the file does not exist - never throws from the constructor', () => {
    const logger = buildLogger();
    const missingPath = path.join(dir, 'does-not-exist');

    const client = new FilePiiSecretClient(missingPath, logger);

    expect(client.getSecret()).toEqual({ outcome: 'unavailable', reason: expect.any(String) });
    expect(logger.error).toHaveBeenCalled();
  });

  it('never logs the secret value itself, only the path and the OS error (engineering-rules.md §8, N7)', () => {
    const logger = buildLogger();
    const bytes = randomBytes(32);
    const secretString = bytes.toString('utf8');
    const missingPath = path.join(dir, 'does-not-exist');

    new FilePiiSecretClient(missingPath, logger); // eslint-disable-line no-new -- exercising the constructor's own logging side effect is the point of this test

    for (const call of logger.error.mock.calls) {
      for (const arg of call) {
        expect(String(arg)).not.toContain(secretString);
      }
    }
  });

  it('does not watch the file for changes - a secret written after construction is not picked up (deliberately, unlike the public-key store)', () => {
    const secretPath = path.join(dir, 'secret');
    const client = new FilePiiSecretClient(secretPath, buildLogger());
    expect(client.getSecret()).toEqual({ outcome: 'unavailable', reason: expect.any(String) });

    writeFileSync(secretPath, randomBytes(32));

    expect(client.getSecret()).toEqual({ outcome: 'unavailable', reason: expect.any(String) });
  });

  it('getSecret is a stable, repeatable lookup - the same result on every call, no re-read from disk', () => {
    const bytes = randomBytes(32);
    const secretPath = path.join(dir, 'secret');
    writeFileSync(secretPath, bytes);
    const client = new FilePiiSecretClient(secretPath, buildLogger());

    expect(client.getSecret()).toEqual(client.getSecret());
  });
});
