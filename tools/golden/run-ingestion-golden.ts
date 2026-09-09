#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { buildGolden, countDecisions, goldenPath, recordGolden, reportFailure, verifyGolden } from './ingestion-golden';
import { captures, type Capture } from './captures';
import { print, printError } from '../lib/print';

/**
 * `tools/golden/run-ingestion-golden.ts` — the decision-level companion to
 * `run-golden.ts` (plan.md §5's exit criterion, "the golden file matches"),
 * for **one** named capture; `--all` runs the whole checked-in registry
 * (`captures.ts`) in one command. Both modes share `ingestion-golden.ts`, so
 * they agree by construction on what "matches the golden" means.
 *
 * `run-golden.ts` proves Kafka *fidelity* - a record survives a real broker
 * round trip unchanged. It cannot say anything about Phase 2's own
 * decisions (canonical selection, classification, payload selection),
 * because every one of those runs entirely inside `processRecord` - a pure
 * function with no I/O (`ingestion.service.ts`'s own module comment). Kafka
 * mechanics (offset advance, consumer-group resume) are proven separately
 * and genuinely live, against a real broker - `plan.md` §5's "Restarting
 * the MLA..." clause. What was still missing is a mechanical check that
 * `processRecord`'s decision for every record in a named capture stays
 * exactly what it was the day the golden was recorded - the exact failure
 * class that hurt the POC twice (a record silently stops being forwarded
 * and nothing errors), applied to this phase's own logic rather than the
 * topic's.
 *
 * **No broker is started here, deliberately.** `processRecord` takes a raw
 * Kafka message value and returns a decision with nothing in between; a
 * round trip through Redpanda would prove nothing about classification that
 * feeding the capture file directly does not already prove, and would only
 * reintroduce the machine-specific `docker compose` friction
 * (`EPICS/PHASE-1-Harness/executive-summary.md`'s closing note) for zero
 * additional evidence.
 *
 * Usage:
 *   npm run golden:ingestion        -- --name raw_topic_slice_partition2 --file <path>
 *   npm run golden:ingestion:record -- --name raw_topic_slice_partition2 --file <path>
 *   npm run golden:ingestion:all                  # every capture in captures.ts - the CI form
 *   npm run golden:ingestion:all -- --record      # re-record the whole set after an intended change
 */

interface Args {
  name: string;
  files: string[];
  record: boolean;
  /** `--all`: run every capture in `tools/golden/captures.ts` instead of one named pair. Phase 7's own first checklist item (plan.md §10). */
  all: boolean;
}

function parseArgs(argv: string[]): Args {
  const args: Args = { name: '', files: [], record: false, all: false };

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
    '--record': () => {
      args.record = true;
    },
    '--all': () => {
      args.all = true;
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

  // `--all` supplies both from the registry, so neither is required with it.
  if (args.all) {
    if (args.name !== '' || args.files.length > 0) {
      throw new Error('--all runs the whole capture registry; it cannot be combined with --name or --file');
    }
    return args;
  }

  if (args.name === '') throw new Error('--name <golden-name> is required (or --all for every capture)');
  if (args.files.length === 0) throw new Error('At least one --file <path> is required (or --all for every capture)');
  return args;
}

/**
 * Guards the capture files themselves, not just the decisions computed from
 * them. A golden alone cannot catch a fixture that lost records:
 * re-recording would simply bake the smaller file in as the new truth.
 * Asserting `captures.ts`'s own stated `recordCount` makes that loud instead.
 */
function checkRecordCount(capture: Capture): string | undefined {
  const decisions = countDecisions(buildGolden(capture.files));
  if (decisions !== capture.recordCount) {
    return `expected ${String(capture.recordCount)} records, capture now holds ${String(decisions)}`;
  }
  return undefined;
}

function recordOne(name: string, files: string[]): void {
  const golden = buildGolden(files);
  print(`Computed ${String(countDecisions(golden))} decision(s) across ${String(Object.keys(golden).length)} partition(s).`);
  recordGolden(name, golden);
  print(`Recorded golden: ${goldenPath(name)}`);
}

/**
 * `plan.md` §10's first Phase 7 item, as one command with one exit code:
 * every capture in `captures.ts` against its own golden.
 *
 * **Every capture runs before anything exits.** Bailing on the first
 * regression would report one failure and hide the other six, which is the
 * opposite of what a regression sweep is for; failures accumulate and the
 * process exits once, non-zero, with all of them printed.
 */
function runAll(record: boolean): void {
  print(`${record ? 'Recording' : 'Verifying'} ${String(captures.length)} capture(s) from the registry.\n`);
  const failures: string[] = [];

  for (const capture of captures) {
    if (record) {
      recordOne(capture.name, capture.files);
      continue;
    }

    const countError = checkRecordCount(capture);
    if (countError !== undefined) {
      printError(`FAIL  ${capture.name} - ${countError}`);
      failures.push(capture.name);
      continue;
    }

    const result = verifyGolden(capture.name, capture.files);
    if (result.status === 'pass') {
      print(`PASS  ${capture.name} - ${String(result.decisions)} decision(s)`);
      continue;
    }
    printError(`FAIL  ${capture.name}`);
    reportFailure(capture.name, result);
    failures.push(capture.name);
  }

  if (failures.length > 0) {
    printError(`\n${String(failures.length)} of ${String(captures.length)} capture(s) FAILED: ${failures.join(', ')}`);
    process.exitCode = 1;
    return;
  }
  if (!record) print(`\nAll ${String(captures.length)} captures match their checked-in ingestion goldens.`);
}

function runOne(args: Args): void {
  print(`Loading source: ${args.files.join(', ')}`);

  if (args.record) {
    recordOne(args.name, args.files);
    return;
  }

  const result = verifyGolden(args.name, args.files);
  if (result.status !== 'pass') {
    reportFailure(args.name, result);
    process.exitCode = 1;
    return;
  }
  print(`Computed ${String(result.decisions)} decision(s).`);
  print(`PASS - "${args.name}" matches its checked-in ingestion golden.`);
}

function main(): void {
  const args = parseArgs(process.argv.slice(2));
  if (args.all) {
    runAll(args.record);
    return;
  }
  runOne(args);
}

main();
