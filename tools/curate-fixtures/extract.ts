#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';

/**
 * Curates the small, purpose-built fixture sets Phase 1's checklist calls
 * for (plan.md §4): "classification cases, the partition-split transaction,
 * the transfer rejection, the FX-quote rejection, and the party-lookup
 * records." Every record below is copied byte-for-byte from
 * `__tests__/fixtures/raw_export_500/raw_export_500.json` - never
 * hand-written (engineering-rules.md §10.3, §14). The partition-split
 * transaction needs no extraction of its own: the whole corridor file at
 * `__tests__/fixtures/DRPP_Kafka_E2E_Pack/04_ZMW_to_EGP_partition_split/`
 * already is that fixture, copied in full.
 *
 * Checked in as a tool, not run-and-discard: if the source export is ever
 * re-pulled from a wider capture window, re-running this script regenerates
 * every curated set from the new source with the same selection logic
 * (engineering-rules.md §11, "verification tools are checked-in code").
 *
 * Usage: npx ts-node --project tools/tsconfig.json tools/curate-fixtures/extract.ts
 */

const REPO_ROOT = join(__dirname, '..', '..');
const SOURCE = join(REPO_ROOT, '__tests__', 'fixtures', 'raw_export_500', 'raw_export_500.json');
const OUT_DIR = join(REPO_ROOT, '__tests__', 'fixtures', 'curated');

interface CaptureRecord {
  partitionID: number;
  offset: number;
  value: { payload: Record<string, unknown> };
}

function getPath(record: CaptureRecord, path: string[]): unknown {
  let cur: unknown = record;
  for (const key of path) {
    if (typeof cur !== 'object' || cur === null || !(key in cur)) return undefined;
    cur = (cur as Record<string, unknown>)[key];
  }
  return cur;
}

function getOperation(record: CaptureRecord): string | undefined {
  return getPath(record, ['value', 'payload', 'metadata', 'trace', 'tags', 'operation']) as string | undefined;
}

function getAction(record: CaptureRecord): string | undefined {
  return getPath(record, ['value', 'payload', 'metadata', 'event', 'action']) as string | undefined;
}

function hasStsRsnInf(record: CaptureRecord): boolean {
  const body = getPath(record, ['value', 'payload', 'content', 'payload']);
  return body !== undefined && JSON.stringify(body).includes('StsRsnInf');
}

interface Provenance {
  label: string;
  sourceIndex: number;
  partitionID: number;
  offset: number;
}

interface CuratedEntry {
  label: string;
  index: number;
  record: CaptureRecord;
}

function writeSet(filename: string, entries: CuratedEntry[]): void {
  const records = entries.map((e) => e.record);
  const provenance: Provenance[] = entries.map((e) => ({
    label: e.label,
    sourceIndex: e.index,
    partitionID: e.record.partitionID,
    offset: e.record.offset,
  }));
  writeFileSync(join(OUT_DIR, filename), `${JSON.stringify(records, null, 2)}\n`);
  writeFileSync(join(OUT_DIR, filename.replace('.json', '.provenance.json')), `${JSON.stringify(provenance, null, 2)}\n`);
}

function main(): void {
  const source = JSON.parse(readFileSync(SOURCE, 'utf-8')) as CaptureRecord[];
  mkdirSync(OUT_DIR, { recursive: true });

  // One record per distinct (operation, start/egress) pair actually observed
  // - full classification-table coverage (core-knowledge.md §2.4), including
  // the party-discovery operations and the `putPartiesErrorByTypeAndID`
  // rejection shape.
  const seen = new Set<string>();
  const classificationCases: CuratedEntry[] = [];
  source.forEach((record, index) => {
    const op = getOperation(record) ?? '(none)';
    const action = getAction(record) ?? '(none)';
    const key = `${op}/${action}`;
    if (seen.has(key)) return;
    seen.add(key);
    classificationCases.push({ label: key, index, record });
  });
  writeSet('classification-cases.json', classificationCases);

  // D1's `prepareTransfer` shape-check: a real rejection, distinguished from
  // an ordinary duplicate by `TxInfAndSts.StsRsnInf` (plan.md §5).
  const transferRejections = source
    .map((record, index) => ({ record, index }))
    .filter(({ record }) => getOperation(record) === 'prepareTransfer' && hasStsRsnInf(record))
    .map(({ record, index }) => ({ label: `prepareTransfer[${index}]`, index, record }));
  writeSet('transfer-rejections.json', transferRejections);

  // The FX-quote rejection shape: no `operation` tag at all, `StsRsnInf`
  // present (`rejected-events.md` §6 Q1; plan.md §5). All 19 - a bounded,
  // fully-enumerable set, not a sample.
  const fxQuoteRejections = source
    .map((record, index) => ({ record, index }))
    .filter(({ record }) => getOperation(record) === undefined && hasStsRsnInf(record))
    .map(({ record, index }) => ({ label: `fxQuoteRejection[${index}]`, index, record }));
  writeSet('fxquote-rejections.json', fxQuoteRejections);

  // Party-lookup records - out of scope for forwarding (US-MLA-02) but must
  // be recognised and explicitly skipped, including the error variant. One
  // record per (operation, start/egress) pair - the first occurrence, not
  // all ~250.
  const partyLookup: CuratedEntry[] = [];
  const partySeen = new Set<string>();
  source.forEach((record, index) => {
    const op = getOperation(record);
    if (op !== 'getPartiesByTypeAndID' && op !== 'putPartiesByTypeAndID' && op !== 'putPartiesErrorByTypeAndID') return;
    const key = `${op}/${getAction(record)}`;
    if (partySeen.has(key)) return;
    partySeen.add(key);
    partyLookup.push({ label: key, index, record });
  });
  writeSet('party-lookup.json', partyLookup);

  writeFileSync(
    join(OUT_DIR, 'README.md'),
    curatedReadme(classificationCases.length, transferRejections.length, fxQuoteRejections.length, partyLookup.length),
  );

  process.stdout.write(
    `Curated: ${classificationCases.length} classification cases, ${transferRejections.length} transfer rejections, ` +
      `${fxQuoteRejections.length} FX-quote rejections, ${partyLookup.length} party-lookup records.\n`,
  );
}

function curatedReadme(classificationCount: number, transferRejCount: number, fxRejCount: number, partyCount: number): string {
  return `<!-- SPDX-License-Identifier: Apache-2.0 -->

# Curated fixtures

Generated by \`tools/curate-fixtures/extract.ts\` from
\`__tests__/fixtures/raw_export_500/raw_export_500.json\`. Every record is
copied byte-for-byte from that export - regenerate with:

\`\`\`
npx ts-node --project tools/tsconfig.json tools/curate-fixtures/extract.ts
\`\`\`

| File | Contents | Count |
| --- | --- | --- |
| \`classification-cases.json\` | One record per distinct (\`operation\`, \`start\`/\`egress\`) pair observed in the export - full classification-table coverage. | ${classificationCount} |
| \`transfer-rejections.json\` | \`prepareTransfer\` records carrying \`TxInfAndSts.StsRsnInf\` - the D1 shape-check case. | ${transferRejCount} |
| \`fxquote-rejections.json\` | No \`operation\` tag, \`StsRsnInf\` present - the FX-quote rejection shape. All observed instances, not a sample. | ${fxRejCount} |
| \`party-lookup.json\` | One record per party-discovery (\`operation\`, action) pair, including the \`putPartiesErrorByTypeAndID\` error variant. | ${partyCount} |

Each \`*.json\` has a matching \`*.provenance.json\` recording, per record: its
label, its index in the source export, and its original \`partitionID\`/\`offset\`
- so a failing test can be traced back to the exact original record
(engineering-rules.md §12).

The partition-split transaction needs no curation of its own: the whole
corridor file at
\`__tests__/fixtures/DRPP_Kafka_E2E_Pack/04_ZMW_to_EGP_partition_split/\`
already is that fixture.
`;
}

main();
