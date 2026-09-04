#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { randomBytes } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { print } from '../lib/print';

/**
 * `tools/pii-secret` - the local secret-generation mechanism US-PII-02 needs
 * to exercise tokenization without a real mounted Kubernetes Secret,
 * mirroring `tools/dfsp-keys/generate-keys.ts`'s role for JWS (Phase 3).
 * Never a substitute for a genuinely provisioned production secret - named
 * ownership and rotation strategy are both still open (`plan.md` §7.1 #2,
 * #4) - only for proving the tokenizer itself is correct.
 *
 * Writes raw random bytes directly to `generated/local.secret` -
 * `FilePiiSecretClient` (`src/clients/pii-secret.client.ts`) reads the file
 * exactly as bytes, no encoding assumed, matching how a real mounted
 * Secret's content is read. Gitignored (`tools/pii-secret/generated/`,
 * repo-root `.gitignore`) - this generates fresh, throwaway local secret
 * material, never a value checked in anywhere.
 */

const GENERATED_DIR = path.join(__dirname, 'generated');
const SECRET_PATH = path.join(GENERATED_DIR, 'local.secret');
const SECRET_BYTES = 32;

const main = (): void => {
  mkdirSync(GENERATED_DIR, { recursive: true });
  writeFileSync(SECRET_PATH, randomBytes(SECRET_BYTES));
  print(`PII tokenization secret written -> ${SECRET_PATH}`);
};

main();
