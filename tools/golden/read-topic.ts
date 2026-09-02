// SPDX-License-Identifier: Apache-2.0
import { setTimeout as sleep } from 'node:timers/promises';
import { Kafka } from 'kafkajs';
import type { ReadBackRecord } from './canonicalize';

const QUIET_PERIOD_MS = 3000;
const POLL_INTERVAL_MS = 250;

/**
 * Reads every record currently on `topic` back from the beginning, using a
 * throwaway consumer group (one per call) so this never collides with, or
 * is affected by, any other consumer's committed offsets - this tool reads
 * the topic, it never joins the MLA's own consumer group.
 *
 * Stops once no new record has arrived for `QUIET_PERIOD_MS` - there is no
 * other reliable "end of topic" signal without knowing the exact expected
 * count up front, and the caller (run-golden.ts) does know that count, so it
 * cross-checks it against what came back rather than trusting this alone.
 */
export async function readTopicBack(brokers: string[], topic: string): Promise<ReadBackRecord[]> {
  const kafka = new Kafka({ clientId: 'cch-mla-golden-readback', brokers });
  const consumer = kafka.consumer({ groupId: `golden-readback-${Date.now()}-${Math.random().toString(36).slice(2)}` });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  const records: ReadBackRecord[] = [];
  let lastReceivedAt = Date.now();
  let running = true;

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      // kafkajs hands back raw header bytes, already the real string value -
      // `build-message.ts` decoded Redpanda Console's JSON-string wrapper
      // once, on the way onto the topic; there is no second layer to strip
      // reading it back.
      const headers: Record<string, string> = {};
      for (const [key, value] of Object.entries(message.headers ?? {})) {
        if (value === undefined) continue;
        headers[key] = Buffer.isBuffer(value) ? value.toString('utf-8') : String(value);
      }
      records.push({
        partition,
        key: message.key?.toString('utf-8') ?? null,
        headers,
        timestampMs: Number(message.timestamp),
        value: message.value?.toString('utf-8') ?? '',
      });
      lastReceivedAt = Date.now();
      // kafkajs's EachMessageHandler type requires a Promise<void> - nothing
      // else here is genuinely async, so this is the whole reason for it.
      await Promise.resolve();
    },
  });

  while (running) {
    await sleep(POLL_INTERVAL_MS);
    if (Date.now() - lastReceivedAt >= QUIET_PERIOD_MS) running = false;
  }

  await consumer.disconnect();
  return records;
}
