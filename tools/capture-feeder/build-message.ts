// SPDX-License-Identifier: Apache-2.0
import type { Message } from 'kafkajs';
import type { FeedItem } from './apply-scenarios';
import { decodeHeaderValue } from '../lib/decode-header';

/**
 * Builds one faithful Kafka message from a capture record, per every rule in
 * environment-simulation.md §3.1: explicit partition (never key-hashed),
 * the record's own key, its headers flattened, its original timestamp.
 * `--corrupt` is the only scenario flag that touches the message bytes themselves.
 */
export function buildMessage(item: FeedItem): { partition: number; message: Message } {
  const { record } = item;

  const headers: Record<string, string> = {};
  for (const header of record.headers) {
    headers[header.key] = decodeHeaderValue(header.value.payload, header.value.encoding);
  }

  let value: string;
  if (item.corrupt) {
    // Deliberately malformed JSON - exercises the unreadable-message skip
    // path (plan.md §5's "Unreadable-record path"), not a schema violation.
    value = `{"corrupted-by":"capture-feeder --corrupt",partitionID:${record.partitionID},offset:${record.offset}`;
  } else {
    value = JSON.stringify(record.value.payload);
  }

  return {
    partition: record.partitionID,
    message: {
      key: record.key.payload,
      value,
      headers,
      timestamp: String(record.timestamp),
    },
  };
}
