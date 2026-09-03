// SPDX-License-Identifier: Apache-2.0
import type { Message } from 'kafkajs';
import type { FeedItem } from './apply-scenarios';
import { resignPayload, tamperPayload } from './resign';
import { decodeHeaderValue } from '../lib/decode-header';
import type { AuditRecordBody } from '../../src/interfaces/audit-record.interface';

/**
 * Builds one faithful Kafka message from a capture record, per every rule in
 * environment-simulation.md §3.1: explicit partition (never key-hashed),
 * the record's own key, its headers flattened, its original timestamp.
 * `--corrupt`, `--strip-signature`, `--resign` and `--tamper-body` are the
 * only scenario flags that touch the message bytes themselves.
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
  } else if (item.stripSignature) {
    const payload = structuredClone(record.value.payload) as {
      content?: { headers?: Record<string, unknown> };
    };
    if (payload.content?.headers !== undefined) {
      delete payload.content.headers['fspiop-signature'];
    }
    value = JSON.stringify(payload);
  } else if (item.resign || item.tamperBody) {
    // Order matters: sign the untouched body first, then tamper - the
    // realistic "signed, then altered in transit" shape US-MLA-05's AC
    // describes (`resign.ts`'s own comment on why).
    let payload = structuredClone(record.value.payload) as unknown as AuditRecordBody;
    if (item.resign) payload = resignPayload(payload);
    if (item.tamperBody) payload = tamperPayload(payload);
    value = JSON.stringify(payload);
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
