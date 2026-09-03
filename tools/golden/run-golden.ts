#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { readFileSync, writeFileSync, existsSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { Kafka } from 'kafkajs';
import { loadRecords } from '../capture-feeder/load-records';
import { produce } from '../capture-feeder/produce';
import type { CliOptions } from '../capture-feeder/types';
import { readTopicBack } from './read-topic';
import { canonicalizeSource, canonicalizeReadBack, groupByPartition } from './canonicalize';
import { toGolden, diffGolden, type GoldenFile, type Mismatch } from './diff';
import { print, printError } from '../lib/print';

/**
 * `tools/golden` — golden-file regression (plan.md §4;
 * environment-simulation.md §3.3). Phase 1 has no envelope-construction
 * logic yet (`continue - before harness.md` §4's "Explicitly not part of
 * this checklist"), so there is nothing downstream of Kafka to run a
 * `ppa-stub`-JSONL diff against - that comparison is exactly what
 * environment-simulation.md §3.3 describes, and it starts paying off from
 * Phase 2 onward, once a real classification/envelope pipeline exists to
 * feed `ppa-stub`.
 *
 * What Phase 1 *can* prove live, and what this tool actually does: produce
 * a capture onto a real broker, read the topic back, and diff the read-back
 * against the source - per partition, in order, ignoring only the one
 * property that is never reproduced (absolute offset). This is the
 * mechanism the exit criterion names directly ("verified by reading the
 * topic back and diffing against the source"), generalised into a
 * reusable, checked-in tool rather than a one-off manual check.
 *
 * Usage:
 *   npm run golden          -- --name 01_MWK_to_ZMW_PRIMARY --file <path>
 *   npm run golden:record   -- --name 01_MWK_to_ZMW_PRIMARY --file <path>
 */

interface Args {
  name: string;
  files: string[];
  brokers: string[];
  record: boolean;
  keepTopic: boolean;
}

function parseArgs(argv: string[]): Args {
  const args: Args = {
    name: '',
    files: [],
    brokers: (process.env.KAFKA_BROKERS ?? 'localhost:19092').split(','),
    record: false,
    keepTopic: false,
  };

  let i = 0;
  const next = (flagName: string): string => {
    i += 1;
    const value = argv[i];
    if (value === undefined) throw new Error(`${flagName} requires a value`);
    return value;
  };

  const handlers: Record<string, (flagName: string) => void> = {
    '--name': (f) => {
      args.name = next(f);
    },
    '--file': (f) => args.files.push(next(f)),
    '--brokers': (f) => {
      args.brokers = next(f).split(',');
    },
    '--record': () => {
      args.record = true;
    },
    '--keep-topic': () => {
      args.keepTopic = true;
    },
  };

  while (i < argv.length) {
    const arg = argv[i];
    if (arg === undefined) break;
    const handler = handlers[arg];
    if (handler === undefined) throw new Error(`Unrecognised argument: ${arg}`);
    handler(arg);
    i += 1;
  }

  if (args.name === '') throw new Error('--name <golden-name> is required');
  if (args.files.length === 0) throw new Error('At least one --file <path> is required');
  return args;
}

const GOLDEN_DIR = join(__dirname, 'goldens');

function goldenPath(name: string): string {
  return join(GOLDEN_DIR, `${name}.golden.json`);
}

function printMismatches(mismatches: Mismatch[]): void {
  const MAX_SHOWN = 10;
  mismatches.slice(0, MAX_SHOWN).forEach((m) => {
    print(`  partition ${m.partition} index ${m.index}:`);
    print(`    expected: ${m.expected !== undefined ? JSON.stringify(m.expected) : '(missing)'}`);
    print(`    actual:   ${m.actual !== undefined ? JSON.stringify(m.actual) : '(missing)'}`);
  });
  if (mismatches.length > MAX_SHOWN) print(`  ... and ${mismatches.length - MAX_SHOWN} more`);
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));

  print(`Loading source: ${args.files.join(', ')}`);
  const sourceRecords = loadRecords(args.files);
  const sourceGolden = toGolden(groupByPartition(sourceRecords.map(canonicalizeSource)));
  const maxPartition = Math.max(...sourceRecords.map((r) => r.partitionID));

  const topic = `golden-${args.name}-${Date.now()}`;
  const kafka = new Kafka({ clientId: 'cch-mla-golden', brokers: args.brokers });
  const admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({ topics: [{ topic, numPartitions: maxPartition + 1 }] });
  print(`Created scratch topic "${topic}" (${maxPartition + 1} partitions).`);

  try {
    const feedOptions: CliOptions = {
      files: args.files,
      topic,
      brokers: args.brokers,
      speedMode: 'burst',
      speedMultiplier: 1,
      duplicateIndices: [],
      dropOperations: [],
      corruptIndices: [],
      stripSignatureIndices: [],
      resignIndices: [],
      tamperBodyIndices: [],
      loop: false,
    };
    // Re-load and feed without going through the CLI's file-based flow twice
    // over stdout - produce() takes items directly.
    const items = sourceRecords.map((record) => ({ record, corrupt: false, stripSignature: false, resign: false, tamperBody: false }));
    await produce(items, feedOptions);

    print('Reading topic back...');
    const readBack = await readTopicBack(args.brokers, topic);
    const readBackGolden = toGolden(groupByPartition(readBack.map(canonicalizeReadBack)));

    print('Diffing read-back against the source...');
    const sourceDiff = diffGolden(sourceGolden, readBackGolden);
    if (!sourceDiff.ok) {
      printError(`FAILED - read-back does not match source (${sourceDiff.mismatches.length} mismatch(es)):`);
      printMismatches(sourceDiff.mismatches);
      process.exitCode = 1;
      return;
    }
    print(`OK - read-back matches source exactly across ${Object.keys(readBackGolden).length} partition(s).`);

    if (args.record) {
      if (!existsSync(GOLDEN_DIR)) mkdirSync(GOLDEN_DIR, { recursive: true });
      writeFileSync(goldenPath(args.name), `${JSON.stringify(readBackGolden, null, 2)}\n`);
      print(`Recorded golden: ${goldenPath(args.name)}`);
      return;
    }

    if (!existsSync(goldenPath(args.name))) {
      printError(`No golden recorded yet for "${args.name}" - run with --record first.`);
      process.exitCode = 1;
      return;
    }
    const storedGolden = JSON.parse(readFileSync(goldenPath(args.name), 'utf-8')) as GoldenFile;
    const regressionDiff = diffGolden(storedGolden, readBackGolden);
    if (!regressionDiff.ok) {
      printError(`REGRESSION - live run differs from the checked-in golden (${regressionDiff.mismatches.length} mismatch(es)):`);
      printMismatches(regressionDiff.mismatches);
      process.exitCode = 1;
      return;
    }
    print(`PASS - "${args.name}" matches its checked-in golden.`);
  } finally {
    if (!args.keepTopic) {
      await admin.deleteTopics({ topics: [topic] });
      print(`Deleted scratch topic "${topic}".`);
    }
    await admin.disconnect();
  }
}

main().catch((error: unknown) => {
  printError(`golden run failed: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`);
  process.exitCode = 1;
});
