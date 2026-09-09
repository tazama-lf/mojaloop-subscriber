// SPDX-License-Identifier: Apache-2.0

/**
 * The seven capture units `plan.md` §10's first Phase 7 item names by hand:
 * "all five folders, the partition-2 slice, and the 500-record export, each
 * against its golden file, in CI."
 *
 * **Why a registry rather than seven shell invocations.** That item's own
 * wording is a list, and the phase's exit criterion requires the list to run
 * *unattended*. Spelling the seven `--name`/`--file` pairs out at each call
 * site (an npm script, a CI job, a developer's terminal) means three copies
 * that drift independently, and a capture silently dropping out of the
 * regression is exactly the failure class golden files exist to catch
 * (`environment-simulation.md` §3.3 - "a record silently stops being
 * forwarded and nothing fails"). One list, imported by every runner, cannot
 * drift out of step with itself.
 *
 * This mirrors `tools/scenario-library/scenarios.ts`'s own established shape:
 * a checked-in registry of named things, each carrying why it is in the list.
 *
 * Paths are repo-root-relative, matching `scenarios.ts` and
 * `load-records.ts`'s own convention (`readFileSync` resolves against the
 * process CWD, which every `npm run` script sets to the repository root).
 */

const PACK = '__tests__/fixtures/DRPP_Kafka_E2E_Pack';

export interface Capture {
  /** Golden-file identity. `run-ingestion-golden.ts` stores it as `ingestion_<name>.golden.json`. */
  name: string;
  /** One or more capture files, passed through to `loadRecords`. */
  files: string[];
  /** What this capture contributes that the others do not - why dropping it would lose coverage. */
  significance: string;
  /** Records the capture holds, verified directly against the files - a cheap tripwire if a fixture is ever truncated or replaced. */
  recordCount: number;
}

export const captures: Capture[] = [
  {
    name: '01_MWK_to_ZMW_PRIMARY',
    files: [`${PACK}/01_MWK_to_ZMW_PRIMARY/raw_messages.json`],
    significance: 'A complete, unmodified corridor transaction - the baseline happy path for canonical selection and classification.',
    recordCount: 20,
  },
  {
    name: '02_ZMW_to_MWK',
    files: [`${PACK}/02_ZMW_to_MWK/raw_messages.json`],
    significance: 'The reverse corridor of 01 - confirms direction is not baked into canonical selection.',
    recordCount: 20,
  },
  {
    name: '03_ZMW_to_MWK_alt',
    files: [`${PACK}/03_ZMW_to_MWK_alt/raw_messages.json`],
    significance: 'A second run of the 02 corridor - the only pair in the pack that can show run-to-run variation within one corridor.',
    recordCount: 20,
  },
  {
    name: '04_ZMW_to_EGP_partition_split',
    files: [`${PACK}/04_ZMW_to_EGP_partition_split/raw_messages.json`],
    significance:
      'The real cross-partition settlement-leg split (environment-simulation.md §3.1) - the one capture where out-of-order cross-partition arrival occurs naturally rather than being forced by a feeder flag.',
    recordCount: 20,
  },
  {
    name: '05_ZMW_to_KES',
    files: [`${PACK}/05_ZMW_to_KES/raw_messages.json`],
    significance: 'A third distinct destination currency - guards against a corridor-specific assumption in classification.',
    recordCount: 20,
  },
  {
    name: 'raw_topic_slice_partition2',
    files: [`${PACK}/raw_topic_slice_partition2.json`],
    significance:
      'A real interleaved single-partition slice - unlike the five corridor folders, it carries several unrelated transactions interleaved as a real consumer actually sees them.',
    recordCount: 41,
  },
  {
    name: 'raw_export_500',
    files: ['__tests__/fixtures/raw_export_500/raw_export_500.json'],
    significance:
      'The full 500-record, 12-partition export - the only capture large enough to exercise every skip reason at once, and the one Phase 6 met its own exit criterion against.',
    recordCount: 500,
  },
];

export function findCapture(name: string): Capture | undefined {
  return captures.find((capture) => capture.name === name);
}
