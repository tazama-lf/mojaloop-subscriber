// SPDX-License-Identifier: Apache-2.0
import { setTimeout as sleep } from 'node:timers/promises';
import { Kafka, type Producer } from 'kafkajs';
import type { CliOptions } from './types';
import type { FeedItem } from './apply-scenarios';
import { buildMessage } from './build-message';
import { print } from '../lib/print';

/**
 * Sends one item, honouring `--speed`. `burst` (default) sends immediately;
 * `real`/`Nx` sleeps for the gap between this item's timestamp and the
 * previous one actually sent, divided by the multiplier
 * (environment-simulation.md §3.1's pacing table).
 */
async function feedGroup(producer: Producer, topic: string, items: FeedItem[], options: CliOptions): Promise<number> {
  let previousTimestamp: number | undefined;
  let sent = 0;
  for (const item of items) {
    if (options.speedMode === 'real' && previousTimestamp !== undefined) {
      const gapMs = (item.record.timestamp - previousTimestamp) / options.speedMultiplier;
      if (gapMs > 0) await sleep(gapMs);
    }
    previousTimestamp = item.record.timestamp;

    const { partition, message } = buildMessage(item);
    await producer.send({ topic, messages: [message], acks: -1 });
    sent += 1;
    print(
      `  -> partition ${partition} offset(orig) ${item.record.offset}` +
        `${item.corrupt ? ' [corrupt]' : ''}${item.stripSignature ? ' [strip-signature]' : ''}`,
    );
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
async function feedOnce(producer: Producer, topic: string, items: FeedItem[], options: CliOptions): Promise<number> {
  const delayed = options.delayPartition;
  if (delayed === undefined) {
    return await feedGroup(producer, topic, items, options);
  }

  const held = items.filter((item) => item.record.partitionID === delayed.partition);
  const rest = items.filter((item) => item.record.partitionID !== delayed.partition);

  const sentRest = await feedGroup(producer, topic, rest, options);
  print(`  ... holding partition ${delayed.partition} back ${delayed.delayMs}ms`);
  await sleep(delayed.delayMs);
  const sentHeld = await feedGroup(producer, topic, held, options);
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

  try {
    let pass = 0;
    do {
      pass += 1;
      if (options.loop) print(`-- loop pass ${pass} --`);
      const sent = await feedOnce(producer, options.topic, items, options);
      print(`Fed ${sent} record(s)${options.loop ? ` (pass ${pass})` : ''}.`);
    } while (options.loop);
  } finally {
    await producer.disconnect();
  }
}
