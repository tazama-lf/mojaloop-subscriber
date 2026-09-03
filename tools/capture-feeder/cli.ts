// SPDX-License-Identifier: Apache-2.0
import type { CliOptions, DelayPartitionSpec, SpeedMode } from './types';

const DEFAULT_TOPIC = 'topic-event-audit';
const DEFAULT_BROKERS = 'localhost:19092';

/** `--speed real` -> multiplier 1; `--speed 4x` -> multiplier 4. */
function parseSpeed(raw: string): { mode: SpeedMode; multiplier: number } {
  if (raw === 'burst') return { mode: 'burst', multiplier: 1 };
  if (raw === 'real') return { mode: 'real', multiplier: 1 };
  const match = /^(\d+(?:\.\d+)?)x$/i.exec(raw);
  if (match?.[1] !== undefined) return { mode: 'real', multiplier: Number(match[1]) };
  throw new Error(`--speed must be "burst", "real", or "Nx" (got "${raw}")`);
}

function parseDelayPartition(raw: string): DelayPartitionSpec {
  // Format: "N=Xms", e.g. "7=5000ms" - hold partition 7 back by 5s.
  const match = /^(\d+)=(\d+)ms$/.exec(raw);
  if (!match?.[1] || !match[2]) {
    throw new Error(`--delay-partition must be "N=Xms" (got "${raw}")`);
  }
  return { partition: Number(match[1]), delayMs: Number(match[2]) };
}

function parseIndexList(raw: string): number[] {
  return raw.split(',').map((piece) => {
    const value = Number(piece.trim());
    if (!Number.isInteger(value) || value < 0) {
      throw new Error(`Invalid index "${piece}" - expected a non-negative integer`);
    }
    return value;
  });
}

/**
 * Minimal hand-rolled parser - one flag vocabulary, all of it enumerated in
 * environment-simulation.md §3.1, not worth a dependency for.
 */
export function parseCliArgs(argv: string[]): CliOptions {
  const options: CliOptions = {
    files: [],
    topic: process.env.KAFKA_AUDIT_TOPIC ?? DEFAULT_TOPIC,
    brokers: (process.env.KAFKA_BROKERS ?? DEFAULT_BROKERS).split(','),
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

  let i = 0;
  const next = (flagName: string): string => {
    i += 1;
    const value = argv[i];
    if (value === undefined) throw new Error(`${flagName} requires a value`);
    return value;
  };

  // A handler per flag, not a growing switch (engineering-rules.md §3's
  // Open/Closed guidance: the axis of change here is "one more flag", so
  // it's structured as data). Each handler mutates `options` in place.
  const handlers: Record<string, (flagName: string) => void> = {
    '--file': (f) => options.files.push(next(f)),
    '--topic': (f) => {
      options.topic = next(f);
    },
    '--brokers': (f) => {
      options.brokers = next(f).split(',');
    },
    '--speed': (f) => {
      const { mode, multiplier } = parseSpeed(next(f));
      options.speedMode = mode;
      options.speedMultiplier = multiplier;
    },
    '--only': (f) => {
      options.only = next(f);
    },
    '--delay-partition': (f) => {
      options.delayPartition = parseDelayPartition(next(f));
    },
    '--duplicate': (f) => options.duplicateIndices.push(...parseIndexList(next(f))),
    '--drop': (f) => options.dropOperations.push(next(f)),
    '--corrupt': (f) => options.corruptIndices.push(...parseIndexList(next(f))),
    '--strip-signature': (f) => options.stripSignatureIndices.push(...parseIndexList(next(f))),
    '--resign': (f) => options.resignIndices.push(...parseIndexList(next(f))),
    '--tamper-body': (f) => options.tamperBodyIndices.push(...parseIndexList(next(f))),
    '--loop': () => {
      options.loop = true;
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

  if (options.files.length === 0) {
    throw new Error('At least one --file <path> is required');
  }

  return options;
}
