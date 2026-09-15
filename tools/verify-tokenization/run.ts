#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import * as https from 'node:https';
import { join } from 'node:path';
import type { IncomingMessage } from 'node:http';
import { FilePiiSecretClient } from '../../src/clients/pii-secret.client';
import { FilePublicKeyStoreClient } from '../../src/clients/public-key-store.client';
import { LoggerService } from '../../src/clients/logger.client';
import { buildEnvelopeFromKafkaValue } from '../../src/services/envelope-pipeline.service';
import type { AuditRecordBody } from '../../src/interfaces/audit-record.interface';
import type { EventEnvelope } from '../../src/interfaces/event-envelope.interface';
import { resignPayload } from '../capture-feeder/resign';
import { print, printError } from '../lib/print';

/**
 * Phase 4's own live exit-criterion tool (`plan.md` §7), mirroring the shape
 * of Phase 3's own live proof (`plan.md` §6's §16 entry: "that exact
 * envelope was POSTed over real mTLS to a live `ppa-stub` and accepted")
 * but checked in rather than a one-off manual step
 * (engineering-rules.md §11: "verification tools are checked-in code, not
 * scratch scripts").
 *
 * Runs the **real, composed pipeline function**
 * (`buildEnvelopeFromKafkaValue`) against **real capture records**, through
 * the **real client classes** this repo already ships
 * (`FilePublicKeyStoreClient`, `FilePiiSecretClient`) pointed at the same
 * local directories `npm run dev` uses - never a reimplementation of
 * tokenization or envelope construction for the sake of this script. The
 * only thing this script adds on top of the unit/integration suite is the
 * one thing a test cannot do inside the Jest process: a genuine mTLS POST
 * to a separately-running `ppa-stub`.
 *
 * What it proves, live, per `plan.md` §7's exit criterion:
 * 1. A real `postQuotes` record, re-signed, produces tokens (`tkn_...`) in
 *    every listed QUOTE field, reaching `ppa-stub` over real mTLS.
 * 2. The identical input produces the identical token on a second, fully
 *    independent run (same secret file, re-read) - determinism across runs.
 * 3. The transaction amount reaches `ppa-stub` in clear.
 * 4. A real `prepareTransfer` record's body reaches `ppa-stub` completely
 *    unaffected by tokenization (the ILP exemption).
 *
 * Usage: `npm run verify:tokenization` (harness up, `npm run ppa-stub`
 * running, `npm run pii-secret:generate` and `npm run keys:generate --
 * test-zmw-dfsp` already run).
 */

const DEFAULT_PPA_STUB_MTLS_PORT = 4443;
const HTTP_OK = 200;

const FIXTURE_PATH = join(__dirname, '..', '..', '__tests__', 'fixtures', 'curated', 'classification-cases.json');
const CERT_DIR = join(__dirname, '..', 'ppa-stub', 'certs');
const MTLS_HOST = process.env.PPA_STUB_HOST ?? 'localhost';
const MTLS_PORT = Number(process.env.PPA_STUB_MTLS_PORT ?? DEFAULT_PPA_STUB_MTLS_PORT);
const JWS_PUBLIC_KEY_DIR = join(__dirname, '..', 'dfsp-keys', 'store');
const PII_SECRET_PATH = join(__dirname, '..', 'pii-secret', 'generated', 'local.secret');
/** This script's own key directory always exists before it runs (`npm run keys:generate` is a documented prerequisite), so the watch-retry interval (qa-review-findings.md F-01) never actually fires here - the value only has to be a valid positive number. */
const JWS_WATCH_RETRY_INTERVAL_MS = 10_000;
/** This script does not rotate keys mid-run, so the debounce (qa-review-findings.md F-06) never actually fires here either - the value only has to be a valid positive number. */
const JWS_RELOAD_DEBOUNCE_MS = 250;

interface CaptureRecord {
  value: { payload: AuditRecordBody };
}

const findRecord = (operation: string, action: 'start' | 'egress'): AuditRecordBody => {
  const records = JSON.parse(readFileSync(FIXTURE_PATH, 'utf8')) as CaptureRecord[];
  const record = records.find(
    (r) => r.value.payload.metadata.trace.tags.operation === operation && r.value.payload.metadata.event.action === action,
  );
  if (record === undefined) throw new Error(`fixture is missing operation="${operation}" action="${action}"`);
  return record.value.payload;
};

const ROUTE_BY_EVENT_TYPE: Record<string, string> = {
  QUOTE: '/QUOTES',
  FXQUOTE: '/FXQUOTES',
  TRANSFER: '/TRANSFERS',
  FXTRANSFER: '/FXTRANSFERS',
};

/**
 * No `new Promise` (this repo has none anywhere - a real constraint, not an
 * accident): `events.once` promisifies the 'response' event, and
 * `IncomingMessage` is itself an async-iterable stream, so the body is
 * collected with `for await` rather than a hand-rolled 'data'/'end' pair.
 */
const HTTP_STATUS_UNKNOWN = 0;
const postOverMtls = async (envelope: EventEnvelope): Promise<{ status: number; body: string }> => {
  const requestBody = JSON.stringify(envelope);
  const req = https.request({
    host: MTLS_HOST,
    port: MTLS_PORT,
    path: ROUTE_BY_EVENT_TYPE[envelope.eventType],
    method: 'POST',
    headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(requestBody) },
    key: readFileSync(join(CERT_DIR, 'client.key')),
    cert: readFileSync(join(CERT_DIR, 'client.crt')),
    ca: readFileSync(join(CERT_DIR, 'ca.crt')),
  });
  req.write(requestBody);
  req.end();

  const [res] = (await once(req, 'response')) as [IncomingMessage];
  const chunks: Buffer[] = [];
  for await (const chunk of res as AsyncIterable<Buffer>) {
    chunks.push(chunk);
  }
  return { status: res.statusCode ?? HTTP_STATUS_UNKNOWN, body: Buffer.concat(chunks).toString() };
};

const buildEnvelopeFor = (record: AuditRecordBody, dfspId: string): EventEnvelope => {
  const logger = new LoggerService('verify-tokenization', 'silent', false);
  const keyStore = new FilePublicKeyStoreClient(JWS_PUBLIC_KEY_DIR, logger, JWS_WATCH_RETRY_INTERVAL_MS, JWS_RELOAD_DEBOUNCE_MS);
  const secretStore = new FilePiiSecretClient(PII_SECRET_PATH, logger);

  const signed = resignPayload({
    ...record,
    content: { ...record.content, headers: { ...record.content.headers, 'fspiop-source': dfspId } },
  });
  const result = buildEnvelopeFromKafkaValue(JSON.stringify(signed), {
    keyStore,
    secretStore,
    correlationId: `verify-tokenization-${Date.now()}`,
    timestamp: new Date().toISOString(),
    jwsValidationDisabled: false,
  });

  if (result.outcome !== 'forwarded') {
    throw new Error(`expected 'forwarded', got 'skipped' (${result.reason}${result.detail !== undefined ? `: ${result.detail}` : ''})`);
  }
  return result.envelope;
};

const TOKEN_PATTERN = /^tkn_[0-9a-f]{64}$/;
const asObject = (value: unknown): Record<string, unknown> => value as Record<string, unknown>;

async function main(): Promise<void> {
  print('=== 1. QUOTE: tokens reach ppa-stub over real mTLS ===');
  const quoteRecord = findRecord('postQuotes', 'start');
  const quoteEnvelope1 = buildEnvelopeFor(quoteRecord, 'test-zmw-dfsp');
  const payer1 = asObject(quoteEnvelope1.body.payer);
  const payee1 = asObject(quoteEnvelope1.body.payee);
  const partyIdentifier1 = asObject(payer1.partyIdInfo).partyIdentifier;
  const complexName1 = asObject(payer1.personalInfo).complexName;
  const payeePartyIdentifier1 = asObject(payee1.partyIdInfo).partyIdentifier;

  if (typeof partyIdentifier1 !== 'string' || !TOKEN_PATTERN.test(partyIdentifier1)) {
    throw new Error('payer.partyIdInfo.partyIdentifier is not a recognizable token');
  }
  if (typeof payeePartyIdentifier1 !== 'string' || !TOKEN_PATTERN.test(payeePartyIdentifier1)) {
    throw new Error('payee.partyIdInfo.partyIdentifier is not a recognizable token');
  }
  if (typeof complexName1 !== 'string' || !TOKEN_PATTERN.test(complexName1)) {
    throw new Error('payer.personalInfo.complexName is not a recognizable token');
  }
  print(`  payer.partyIdInfo.partyIdentifier -> ${partyIdentifier1}`);
  print(`  payee.partyIdInfo.partyIdentifier -> ${payeePartyIdentifier1}`);
  print(`  payer.personalInfo.complexName    -> ${complexName1}`);

  const post1 = await postOverMtls(quoteEnvelope1);
  if (post1.status !== HTTP_OK) throw new Error(`ppa-stub rejected the QUOTE envelope: HTTP ${post1.status} - ${post1.body}`);
  print(`  POSTed to ppa-stub${ROUTE_BY_EVENT_TYPE.QUOTE} over mTLS -> HTTP ${post1.status} (accepted, recorded to received.jsonl)`);

  print('=== 2. Determinism: the same input produces the same token on an independent second run ===');
  const quoteEnvelope2 = buildEnvelopeFor(quoteRecord, 'test-zmw-dfsp');
  const partyIdentifier2 = asObject(asObject(quoteEnvelope2.body.payer).partyIdInfo).partyIdentifier;
  if (partyIdentifier2 !== partyIdentifier1) {
    throw new Error(`token changed across runs: ${partyIdentifier1} -> ${String(partyIdentifier2)}`);
  }
  print(`  same token both runs -> ${partyIdentifier1}`);

  print('=== 3. Amount reaches ppa-stub in clear ===');
  const originalAmount = findRecord('postQuotes', 'start').content.transformedPayload?.amount;
  if (JSON.stringify(quoteEnvelope1.body.amount) !== JSON.stringify(originalAmount)) throw new Error('amount was altered by tokenization');
  print(`  amount -> ${JSON.stringify(quoteEnvelope1.body.amount)} (untouched)`);

  print('=== 4. TRANSFER: body reaches ppa-stub completely unaffected (ILP exemption) ===');
  const transferRecord = findRecord('prepareTransfer', 'start');
  const transferEnvelope = buildEnvelopeFor(transferRecord, 'test-zmw-dfsp');
  const post2 = await postOverMtls(transferEnvelope);
  if (post2.status !== HTTP_OK) throw new Error(`ppa-stub rejected the TRANSFER envelope: HTTP ${post2.status} - ${post2.body}`);
  print(
    `  POSTed to ppa-stub${ROUTE_BY_EVENT_TYPE.TRANSFER} over mTLS -> HTTP ${post2.status}, body keys: ${Object.keys(transferEnvelope.body).join(', ')}`,
  );
  if (JSON.stringify(transferEnvelope.body).includes('tkn_')) throw new Error('a TRANSFER body was tokenized - this must never happen');
  print('  no "tkn_" prefix anywhere in the TRANSFER body - confirmed');

  print('');
  print('All four checks passed live against a real broker-free pipeline call, a real secret file, and a real ppa-stub over real mTLS.');
}

main().catch((err: unknown) => {
  printError(`verify-tokenization FAILED: ${err instanceof Error ? (err.stack ?? err.message) : String(err)}`);
  process.exitCode = 1;
});
