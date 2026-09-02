// SPDX-License-Identifier: Apache-2.0
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import type { EventEnvelope } from '../../src/interfaces/event-envelope.interface';

/**
 * Records every accepted envelope, in receipt order, to JSONL - the input
 * to golden-file regression (environment-simulation.md §3.2, §3.3). One
 * line per envelope; append-only for the life of the process, reset
 * explicitly between runs via `reset()` (wired to `POST /control/reset`)
 * rather than implicitly on every restart, so a human can also inspect a
 * run's output after the process exits.
 */
class Recorder {
  private readonly outputPath: string;

  constructor(outputPath: string) {
    this.outputPath = outputPath;
  }

  reset(): void {
    const dir = dirname(this.outputPath);
    if (!existsSync(dir)) mkdirSync(dir, { recursive: true });
    writeFileSync(this.outputPath, '');
  }

  record(envelope: EventEnvelope): void {
    appendFileSync(this.outputPath, `${JSON.stringify(envelope)}\n`);
  }
}

export function createRecorder(outputPath: string): Recorder {
  const recorder = new Recorder(outputPath);
  recorder.reset();
  return recorder;
}

export type { Recorder };
