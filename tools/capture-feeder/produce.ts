// SPDX-License-Identifier: Apache-2.0
import { setTimeout as sleep } from 'node:timers/promises';
import { Kafka, type Producer } from 'kafkajs';
import type { CliOptions } from './types';
import type { FeedItem } from './apply-scenarios';
import { buildMessage } from './build-message';
import { print } from '../lib/print';

/**
 * Paces sends at a target rate (`--tps`) against an accumulating schedule
 * rather than sleeping a fixed interval per record.
 *
 * The naive form - `await sleep(1000 / tps)` each time round - silently
 * undershoots: every send's own duration is added to the interval, so the
 * achieved rate is `1000 / (interval + sendMs)` and drifts further behind
 * the longer the run lasts. That would make a 30-minute sustained test
 * report a target it never actually applied. Accumulating `nextAt` instead
 * makes each sleep relative to when the record was *due*, so a slow send is
 * absorbed by the next wait instead of pushing the whole schedule back.
 *
 * When the producer genuinely cannot keep up, `nextAt` falls behind `now`,
 * the wait goes negative and sends proceed without delay - the run then
 * reports an achieved rate below target, which is the honest result rather
 * than a hidden one.
 */
function createPacer(tps: number): () => Promise<void> {
  const intervalMs = 1000 / tps;
  let nextAt: number | undefined;
  return async (): Promise<void> => {
    const now = performance.now();
    nextAt = nextAt === undefined ? now : nextAt + intervalMs;
    const waitMs = nextAt - now;
    if (waitMs > 0) await sleep(waitMs);
  };
}

interface FeedContext {
  producer: Producer;
  topic: string;
  options: CliOptions;
  /** Present only under `--tps`; created once in `produce` so the rate stays continuous across groups and loop passes. */
  pace?: () => Promise<void>;
}

/**
 * Sends one item, honouring `--speed` or `--tps`. `burst` (default) sends
 * immediately; `real`/`Nx` sleeps for the gap between this item's timestamp
 * and the previous one actually sent, divided by the multiplier
 * (environment-simulation.md §3.1's pacing table); `--tps` holds a fixed
 * target rate via `pace`.
 */
async function feedGroup(ctx: FeedContext, items: FeedItem[]): Promise<number> {
  const { producer, topic, options, pace } = ctx;
  let previousTimestamp: number | undefined;
  let sent = 0;
  for (const item of items) {
    if (pace !== undefined) await pace();
    if (options.speedMode === 'real' && previousTimestamp !== undefined) {
      const gapMs = (item.record.timestamp - previousTimestamp) / options.speedMultiplier;
      if (gapMs > 0) await sleep(gapMs);
    }
    previousTimestamp = item.record.timestamp;

    const { partition, message } = buildMessage(item);
    await producer.send({ topic, messages: [message], acks: -1 });
    sent += 1;
    if (!options.quiet) {
      print(
        `  -> partition ${partition} offset(orig) ${item.record.offset}` +
          `${item.corrupt ? ' [corrupt]' : ''}${item.stripSignature ? ' [strip-signature]' : ''}`,
      );
    }
  }
  return sent;
}

/**
 * Runs one full feed pass. `--delay-partition` is realised by holding that
 * partition's items back as a second group, sent only after the first group
 * has gone out and the configured delay has elapsed - deterministic
 * out-of-order arrival, per environment-simulation.md §3.1's pacing table
 * ("forces fulfil-before-prepare deterministically instead of hoping the
 * natural split reproduces").
 */
async function feedOnce(ctx: FeedContext, items: FeedItem[]): Promise<number> {
  const delayed = ctx.options.delayPartition;
  if (delayed === undefined) {
    return await feedGroup(ctx, items);
  }

  const held = items.filter((item) => item.record.partitionID === delayed.partition);
  const rest = items.filter((item) => item.record.partitionID !== delayed.partition);

  const sentRest = await feedGroup(ctx, rest);
  print(`  ... holding partition ${delayed.partition} back ${delayed.delayMs}ms`);
  await sleep(delayed.delayMs);
  const sentHeld = await feedGroup(ctx, held);
  return sentRest + sentHeld;
}

export async function produce(items: FeedItem[], options: CliOptions): Promise<void> {
  // Every message below carries an explicit `partition` (environment-simulation.md
  // §3.1's faithfulness rule), so kafkajs's default partitioner is never
  // actually invoked - silence its migration warning rather than pin a
  // partitioner that does nothing here.
  process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';
  const kafka = new Kafka({ clientId: 'cch-mla-capture-feeder', brokers: options.brokers });
  const producer = kafka.producer();
  await producer.connect();
  print(`Connected to ${options.brokers.join(',')}, producing to "${options.topic}"`);
  const ctx: FeedContext = {
    producer,
    topic: options.topic,
    options,
    pace: options.tps === undefined ? undefined : createPacer(options.tps),
  };

  try {
    let pass = 0;
    do {
      pass += 1;
      if (options.loop) print(`-- loop pass ${pass} --`);
      const sent = await feedOnce(ctx, items);
      print(`Fed ${sent} record(s)${options.loop ? ` (pass ${pass})` : ''}.`);
    } while (options.loop);
  } finally {
    await producer.disconnect();
  }
}
