import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  CompressionCodec,
  DecoderError,
  LengthFieldBasedFrameDecoder,
  LengthFieldPrepender,
} from '../../../src/codec/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

describe('CompressionCodec', (): void => {
  test('roundtrips framed zstd and gzip payloads across the minBytes threshold', async (): Promise<void> => {
    for (const algorithm of ['zstd', 'gzip'] as const) {
      const codec = new CompressionCodec({
        /**
         * Algorithm under test
         */
        algorithm,
        /**
         * Compress payloads of 64 bytes or more
         */
        minBytes: 64,
        /**
         * Explicit compression level
         */
        level: 3,
      })
      const sender = new Harness(
        new LengthFieldPrepender({
          /**
           * 4-byte frame prefix
           */
          lengthFieldLength: 4,
        }),
        codec,
      )
      const receiver = new Harness(
        new LengthFieldBasedFrameDecoder({
          /**
           * Frame cap
           */
          maxFrameLength: 1024 * 1024,
          /**
           * 4-byte frame prefix
           */
          lengthFieldLength: 4,
          /**
           * Strip frame length header
           */
          initialBytesToStrip: 4,
        }),
        new CompressionCodec({
          /**
           * Algorithm under test
           */
          algorithm,
          /**
           * Same threshold
           */
          minBytes: 64,
        }),
      )

      const small = ByteBuf.fromString('hello world')
      const largeText = 'compressed payload '.repeat(40)
      const large = ByteBuf.fromString(largeText)

      sender.channel.writeAndFlush(small)
      await sender.channel.flushed()
      const smallWire = Uint8Array.from(sender.transport.written())
      expect<number | undefined>(smallWire[4]).toBe(
        CompressionCodec.uncompressedFlag,
      )

      const beforeLarge = smallWire.length
      sender.channel.writeAndFlush(large)
      await sender.channel.flushed()
      const allWire = Uint8Array.from(sender.transport.written())
      expect<number | undefined>(allWire[beforeLarge + 4]).toBe(
        CompressionCodec.compressedFlag,
      )
      expect<number>(allWire.length - beforeLarge).toBeLessThan(
        largeText.length,
      )

      await receiver.feed(allWire)

      expect<string[]>(receiver.texts()).toEqual(['hello world', largeText])
      expect<string[]>(receiver.errors()).toEqual([])
    }
  })

  test('rejects invalid flags, corrupt streams and decompression bombs', (): void => {
    const zstd = new Harness(
      new CompressionCodec({
        /**
         * Tight output cap
         */
        maxDecompressedBytes: 4096,
        /**
         * Tight expansion cap
         */
        maxCompressionRatio: 10,
      }),
    )

    zstd.channel.receive(ByteBuf.wrap(Uint8Array.of(0x02, 0x01)), 2)
    zstd.channel.receive(ByteBuf.wrap(Uint8Array.of(0x01, 0xff, 0x00)), 3)

    const ratioBomb = Bun.zstdCompressSync(new Uint8Array(2048))
    const ratioFrame = new Uint8Array(ratioBomb.length + 1)
    ratioFrame[0] = CompressionCodec.compressedFlag
    ratioFrame.set(ratioBomb, 1)
    zstd.channel.receive(ByteBuf.wrap(ratioFrame), ratioFrame.length)

    const sizeBomb = Bun.zstdCompressSync(new Uint8Array(8192))
    const sizeFrame = new Uint8Array(sizeBomb.length + 1)
    sizeFrame[0] = CompressionCodec.compressedFlag
    sizeFrame.set(sizeBomb, 1)
    zstd.channel.receive(ByteBuf.wrap(sizeFrame), sizeFrame.length)

    expect<boolean>(
      zstd.recorder.errors.every(
        (error: unknown): boolean => error instanceof DecoderError,
      ),
    ).toBe(true)
    expect<string[]>(zstd.errors()).toEqual([
      'Compression flag is invalid',
      'Compressed frame is invalid',
      'Compression ratio is too high',
      'Decompressed frame is too large',
    ])

    const gzip = new Harness(
      new CompressionCodec({
        /**
         * Gzip algorithm
         */
        algorithm: 'gzip',
        /**
         * Tight expansion cap
         */
        maxCompressionRatio: 10,
      }),
    )
    const gzipBomb = Bun.gzipSync(new Uint8Array(4096))
    const gzipFrame = new Uint8Array(gzipBomb.length + 1)
    gzipFrame[0] = CompressionCodec.compressedFlag
    gzipFrame.set(gzipBomb, 1)
    gzip.channel.receive(ByteBuf.wrap(gzipFrame), gzipFrame.length)

    expect<string[]>(gzip.errors()).toEqual(['Compression ratio is too high'])
  })
})
