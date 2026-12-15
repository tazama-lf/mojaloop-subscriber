// SPDX-License-Identifier: Apache-2.0
import { CompressionCodecs, CompressionTypes } from 'kafkajs';
import '../src/clients/kafka.client';

/** Real kafkajs and real codecs, unlike kafka.client.test.ts: a missing codec stops consumption for good, so registration is checked end to end. */

interface Codec {
  compress: (encoder: { buffer: Buffer }) => Promise<Buffer>;
  decompress: (buffer: Buffer) => Promise<Buffer>;
}

describe('compression codecs', () => {
  it('registers LZ4 and Snappy, so a batch in either never crashes the consumer', () => {
    expect(CompressionCodecs[CompressionTypes.LZ4]).toBeDefined();
    expect(CompressionCodecs[CompressionTypes.Snappy]).toBeDefined();
  });

  it('round-trips a Snappy-compressed payload', async () => {
    const codec = (CompressionCodecs[CompressionTypes.Snappy] as () => Codec)();
    const payload = Buffer.from(JSON.stringify({ metadata: { trace: { tags: { operation: 'prepareTransfer' } } } }));

    const compressed = await codec.compress({ buffer: payload });

    expect(await codec.decompress(compressed)).toEqual(payload);
  });
});
