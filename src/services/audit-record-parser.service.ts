// SPDX-License-Identifier: Apache-2.0
import type { AuditRecordBody, RecordAction } from '../interfaces/audit-record.interface';

/**
 * Reads a raw Kafka message value into a typed `AuditRecordBody`, or reports
 * why it could not be. This is the boundary parse - every field checked here
 * is one a later pipeline stage already dereferences unguarded. Fields
 * nothing downstream reads (`content.headers`, `id`, `type`) are deliberately
 * not validated here.
 */

const VALID_ACTIONS: ReadonlySet<string> = new Set<RecordAction>(['start', 'egress']);

const isRecord = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null;

/** Only the paths downstream code dereferences unguarded: `metadata.event.action`, `metadata.trace.tags`, and that `content` is an object. */
const hasAuditRecordShape = (value: unknown): value is AuditRecordBody => {
  if (!isRecord(value)) return false;

  const { content, metadata } = value;
  if (!isRecord(content)) return false;
  if (!isRecord(metadata)) return false;

  const { event, trace } = metadata;
  if (!isRecord(event) || typeof event.action !== 'string' || !VALID_ACTIONS.has(event.action)) return false;
  if (!isRecord(trace) || !isRecord(trace.tags)) return false;

  return true;
};

/** Never a bare `AuditRecordBody | undefined` - the caller needs to log/alert on *why* a record was unreadable, not just that it was. */
export type ParseResult =
  { readonly outcome: 'parsed'; readonly record: AuditRecordBody } | { readonly outcome: 'unreadable'; readonly reason: string };

/** Decodes the raw Kafka message value. A transport parse only - no base64 step here (`payload-selection.service.ts`). */
export const parseAuditRecord = (value: string | null): ParseResult => {
  if (value === null) {
    return { outcome: 'unreadable', reason: 'empty Kafka message value' };
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch (err) {
    return { outcome: 'unreadable', reason: `malformed JSON: ${err instanceof Error ? err.message : String(err)}` };
  }

  if (!hasAuditRecordShape(parsed)) {
    return { outcome: 'unreadable', reason: 'not a topic-event-audit record - missing or malformed metadata/content' };
  }

  return { outcome: 'parsed', record: parsed };
};
