#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { generateKeyPairSync } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { print, printError } from '../lib/print';

/**
 * `tools/dfsp-keys` — the local keypair mechanism `plan.md` §6 names as the
 * only honest way to exercise US-MLA-05 without real DFSP keys ("build
 * against locally re-signed fixtures ... this proves the mechanism
 * honestly"; `plan.md` §13.1/§14 Q1 — real COMESA/DFSP keys stay blocked).
 * Never a substitute for genuine verification, only for proving the
 * verifier itself is correct.
 *
 * Writes two files per DFSP id: a public key into `store/`, the directory
 * `FilePublicKeyStoreClient` (`src/clients/public-key-store.client.ts`)
 * reads at runtime via `JWS_PUBLIC_KEY_DIR` (default: this very directory,
 * `config.service.ts`) — so a generated key is live the moment this script
 * writes it, no restart, exactly the AC it exists to demonstrate — and a
 * private key into `private/`, which only `capture-feeder --resign` reads
 * (`resign.ts`). Both directories are gitignored (`*.pem`/`*.key`,
 * repo-root `.gitignore`) - this generates fresh, throwaway local key
 * material, never a secret checked in anywhere.
 */

const STORE_DIR = path.join(__dirname, 'store');
const PRIVATE_DIR = path.join(__dirname, 'private');
const RSA_MODULUS_LENGTH = 2048;

const generateFor = (dfspId: string): void => {
  const { publicKey, privateKey } = generateKeyPairSync('rsa', { modulusLength: RSA_MODULUS_LENGTH });
  mkdirSync(STORE_DIR, { recursive: true });
  mkdirSync(PRIVATE_DIR, { recursive: true });

  const publicPath = path.join(STORE_DIR, `${dfspId}.pem`);
  const privatePath = path.join(PRIVATE_DIR, `${dfspId}.key`);
  writeFileSync(publicPath, publicKey.export({ type: 'pkcs1', format: 'pem' }));
  writeFileSync(privatePath, privateKey.export({ type: 'pkcs1', format: 'pem' }));

  print(`${dfspId}: public key -> ${publicPath} (registered with MLA), private key -> ${privatePath} (for --resign)`);
};

const main = (): void => {
  const dfspIds = process.argv.slice(2);
  if (dfspIds.length === 0) {
    printError('Usage: npm run keys:generate -- <dfspId> [<dfspId> ...]');
    printError('Example: npm run keys:generate -- test-mwk-dfsp');
    process.exitCode = 1;
    return;
  }
  dfspIds.forEach(generateFor);
};

main();
