#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
import { scenarios, findScenario, type Scenario } from './scenarios';
import { parseCliArgs } from '../capture-feeder/cli';
import { loadRecords } from '../capture-feeder/load-records';
import { applyScenarios } from '../capture-feeder/apply-scenarios';
import { produce } from '../capture-feeder/produce';
import { print, printError } from '../lib/print';

const CONTROL_PORT = process.env.PPA_STUB_CONTROL_PORT ?? '4001';

function listScenarios(): void {
  const byCategory = new Map<string, Scenario[]>();
  for (const scenario of scenarios) {
    const list = byCategory.get(scenario.category) ?? [];
    list.push(scenario);
    byCategory.set(scenario.category, list);
  }
  for (const [category, list] of byCategory) {
    print(`\n${category}:`);
    for (const scenario of list) {
      print(`  ${scenario.name}${scenario.runnableNow ? '' : ' (not runnable yet)'}`);
      print(`    ${scenario.description}`);
      print(`    exercises: ${scenario.exercises}`);
    }
  }
}

async function runFeederScenario(scenario: Scenario): Promise<void> {
  const args = parseCliArgs(scenario.feederArgs ?? []);
  const records = loadRecords(args.files);
  const { items } = applyScenarios(records, args);
  await produce(items, args);
}

async function runStubFaultScenario(scenario: Scenario): Promise<void> {
  const response = await fetch(`http://localhost:${CONTROL_PORT}/control`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(scenario.stubControl),
  });
  const body: unknown = await response.json();
  print(`ppa-stub control set: ${JSON.stringify(body)}`);
  print('ppa-stub will now apply this fault to every business-endpoint call until reset.');
  print(`Reset with: curl -X POST http://localhost:${CONTROL_PORT}/control/reset`);
}

async function main(): Promise<void> {
  const name = process.argv.slice(2).at(0);
  if (name === undefined || name === '--list') {
    listScenarios();
    return;
  }

  const scenario = findScenario(name);
  if (scenario === undefined) {
    printError(`Unknown scenario "${name}". Run with --list to see all scenarios.`);
    process.exitCode = 1;
    return;
  }

  print(`Scenario: ${scenario.name}`);
  print(`  ${scenario.description}`);
  print(`  exercises: ${scenario.exercises}`);

  if (!scenario.runnableNow || scenario.category === 'infra') {
    print(`\n${scenario.note ?? 'This scenario is a documented procedure, not an automated run - see the description above.'}`);
    return;
  }

  if (scenario.category === 'feeder') {
    await runFeederScenario(scenario);
  } else {
    // The only remaining case once 'infra' has already returned above.
    await runStubFaultScenario(scenario);
  }
}

main().catch((error: unknown) => {
  printError(`scenario run failed: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`);
  process.exitCode = 1;
});
