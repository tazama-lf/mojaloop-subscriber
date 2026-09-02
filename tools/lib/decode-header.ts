// SPDX-License-Identifier: Apache-2.0

/**
 * Recovers a capture header's real string value. Redpanda Console exports
 * text-encoded header values JSON-stringified (e.g. `"\"test=1\""`); parsing
 * gets back the literal bytes a real consumer would read. Shared between
 * `capture-feeder` (which produces the header) and `tools/golden` (which
 * must decode it identically to compare fairly).
 */
export function decodeHeaderValue(payload: string, encoding: string): string {
  if (encoding !== 'text') return payload;
  try {
    return JSON.parse(payload) as string;
  } catch {
    return payload;
  }
}
