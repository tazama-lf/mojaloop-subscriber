#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { parseCliArgs } from './cli';
import { loadRecords, filterByTransaction } from './load-records';
import { applyScenarios } from './apply-scenarios';
import { produce } from './produce';
import { print, printError } from '../lib/print';

/**
 * `capture-feeder` — the topic simulator (plan.md §4; environment-simulation.md
 * §3.1). Reads one or more capture files and produces each record onto
 * `topic-event-audit`, faithfully: explicit per-message partition, per-partition
 * offset order, the original key and headers, the original timestamp. See
 * `tools/README.md` for the full flag reference and worked examples.
 */
async function main(): Promise<void> {
  const options = parseCliArgs(process.argv.slice(2));

  print(`Loading: ${options.files.join(', ')}`);
  let records = loadRecords(options.files);
  print(`Loaded ${records.length} record(s).`);

  if (options.only !== undefined) {
    records = filterByTransaction(records, options.only);
    print(`Filtered to ${records.length} record(s) matching "${options.only}".`);
  }

  const { items, resignSkipped } = applyScenarios(records, options);
  if (items.length !== records.length) {
    print(`Scenario flags applied: ${records.length} -> ${items.length} item(s) to send.`);
  }
  if (resignSkipped > 0) {
    print(
      `--resign: ${resignSkipped} record(s) skipped - no signable body or no fspiop-source. ` +
        'These are structural skips (egress and party-lookup records) that never reach JWS verification, so nothing is lost by not signing them.',
    );
  }

  await produce(items, options);
}

main().catch((error: unknown) => {
  printError(`capture-feeder failed: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`);
  process.exitCode = 1;
});
