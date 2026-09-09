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

function parseIndex(piece: string, raw: string): number {
  const value = Number(piece.trim());
  if (!Number.isInteger(value) || value < 0) {
    throw new Error(`Invalid index "${piece}" in "${raw}" - expected a non-negative integer`);
  }
  return value;
}

/**
 * A comma-separated list of indices, each either a single position (`10`) or
 * an inclusive range (`0-499`).
 *
 * Ranges exist for Phase 7's load test (plan.md §10): measuring ack latency
 * requires records that actually reach PPA, and every real captured signature
 * fails verification against locally generated keys (§13.1 - the DFSP public
 * keys are still unavailable), so a load feed has to re-sign its whole input.
 * Naming 500 indices individually to do that is not a usable interface.
 * Ranges are bounded by what the caller writes rather than by the record
 * count, so an over-wide range (`--resign 0-9999` on a 500-record capture) is
 * harmless - these lists are membership tests, not iteration bounds.
 */
function parseIndexList(raw: string): number[] {
  return raw.split(',').flatMap((piece) => {
    const rangeMatch = /^\s*(\d+)\s*-\s*(\d+)\s*$/.exec(piece);
    if (rangeMatch?.[1] !== undefined && rangeMatch[2] !== undefined) {
      const start = parseIndex(rangeMatch[1], raw);
      const end = parseIndex(rangeMatch[2], raw);
      if (end < start) throw new Error(`Invalid range "${piece.trim()}" - end is before start`);
      return Array.from({ length: end - start + 1 }, (_unused, offset) => start + offset);
    }
    return [parseIndex(piece, raw)];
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
    quiet: false,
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
    '--tps': (f) => {
      const value = Number(next(f));
      if (!Number.isFinite(value) || value <= 0) throw new Error(`--tps must be a positive number (got "${String(value)}")`);
      options.tps = value;
      // The per-record line would itself throttle the producer at these rates.
      options.quiet = true;
    },
    '--quiet': () => {
      options.quiet = true;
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

  // Both express a send rate; honouring one would silently ignore the other.
  if (options.tps !== undefined && options.speedMode === 'real') {
    throw new Error('--tps and --speed real/Nx both set the send rate - use one or the other');
  }

  return options;
}
