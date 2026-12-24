import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  CompressionCodec,
  LengthFieldBasedFrameDecoder,
  LengthFieldPrepender,
} from '../../../src/codec/index.ts'
import { DecoderError } from '../../../src/error/index.ts'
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

  test('rejects invalid flags, corrupt streams and decompression bombs and closes the channel', (): void => {
    const makeZstd = (): Harness =>
      new Harness(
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

    const badFlag = makeZstd()
    badFlag.channel.receive(ByteBuf.wrap(Uint8Array.of(0x02, 0x01)), 2)
    expect<boolean>(badFlag.transport.ended).toBe(true)
    expect<boolean>(badFlag.recorder.errors[0] instanceof DecoderError).toBe(
      true,
    )
    expect<string[]>(badFlag.errors()).toEqual(['Compression flag is invalid'])

    const corrupt = makeZstd()
    corrupt.channel.receive(ByteBuf.wrap(Uint8Array.of(0x01, 0xff, 0x00)), 3)
    expect<boolean>(corrupt.transport.ended).toBe(true)
    expect<string[]>(corrupt.errors()).toEqual(['Compressed frame is invalid'])

    const ratioBomb = Bun.zstdCompressSync(new Uint8Array(2048))
    const ratioFrame = new Uint8Array(ratioBomb.length + 1)
    ratioFrame[0] = CompressionCodec.compressedFlag
    ratioFrame.set(ratioBomb, 1)
    const ratioHarness = makeZstd()
    ratioHarness.channel.receive(ByteBuf.wrap(ratioFrame), ratioFrame.length)
    expect<boolean>(ratioHarness.transport.ended).toBe(true)
    expect<string[]>(ratioHarness.errors()).toEqual([
      'Compression ratio is too high',
    ])

    const sizeBomb = Bun.zstdCompressSync(new Uint8Array(8192))
    const sizeFrame = new Uint8Array(sizeBomb.length + 1)
    sizeFrame[0] = CompressionCodec.compressedFlag
    sizeFrame.set(sizeBomb, 1)
    const sizeHarness = makeZstd()
    sizeHarness.channel.receive(ByteBuf.wrap(sizeFrame), sizeFrame.length)
    expect<boolean>(sizeHarness.transport.ended).toBe(true)
    expect<string[]>(sizeHarness.errors()).toEqual([
      'Decompressed frame is too large',
    ])

    const noFcsZstd = Uint8Array.of(
      CompressionCodec.compressedFlag,
      0x28,
      0xb5,
      0x2f,
      0xfd,
      0x00,
      0x00,
      0x09,
      0x00,
      0x00,
      0x41,
    )
    const noFcsHarness = makeZstd()
    noFcsHarness.channel.receive(ByteBuf.wrap(noFcsZstd), noFcsZstd.length)
    expect<boolean>(noFcsHarness.transport.ended).toBe(true)
    expect<string[]>(noFcsHarness.errors()).toEqual([
      'Compressed frame is invalid',
    ])

    const skippableZstd = Uint8Array.of(
      CompressionCodec.compressedFlag,
      0x50,
      0x2a,
      0x4d,
      0x18,
      0x00,
      0x00,
      0x00,
      0x00,
    )
    const skippableHarness = makeZstd()
    skippableHarness.channel.receive(
      ByteBuf.wrap(skippableZstd),
      skippableZstd.length,
    )
    expect<boolean>(skippableHarness.transport.ended).toBe(true)
    expect<string[]>(skippableHarness.errors()).toEqual([
      'Compressed frame is invalid',
    ])

    const single = Bun.zstdCompressSync(new Uint8Array(64).fill(65))
    const concatenated = new Uint8Array(1 + single.length * 2)
    concatenated[0] = CompressionCodec.compressedFlag
    concatenated.set(single, 1)
    concatenated.set(single, 1 + single.length)
    const concatHarness = makeZstd()
    concatHarness.channel.receive(
      ByteBuf.wrap(concatenated),
      concatenated.length,
    )
    expect<boolean>(concatHarness.transport.ended).toBe(true)
    expect<string[]>(concatHarness.errors()).toEqual([
      'Compressed frame is invalid',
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

    expect<boolean>(gzip.transport.ended).toBe(true)
    expect<string[]>(gzip.errors()).toEqual(['Compression ratio is too high'])

    const gzipSize = new Harness(
      new CompressionCodec({
        /**
         * Gzip algorithm
         */
        algorithm: 'gzip',
        /**
         * Tight size cap below ratio limit
         */
        maxDecompressedBytes: 512,
        /**
         * High ratio cap so size cap triggers first
         */
        maxCompressionRatio: 1000,
      }),
    )
    const bigGzip = Bun.gzipSync(new Uint8Array(128 * 1024))
    const bigGzipFrame = new Uint8Array(bigGzip.length + 1)
    bigGzipFrame[0] = CompressionCodec.compressedFlag
    bigGzipFrame.set(bigGzip, 1)
    gzipSize.channel.receive(ByteBuf.wrap(bigGzipFrame), bigGzipFrame.length)
    expect<boolean>(gzipSize.transport.ended).toBe(true)
    expect<string[]>(gzipSize.errors()).toEqual([
      'Decompressed frame is too large',
    ])
  })

  test('falls back to uncompressed for incompressible data and stages directly onto the socket', async (): Promise<void> => {
    const direct = new Harness(
      new CompressionCodec({
        /**
         * Low threshold so random bytes attempt compression
         */
        minBytes: 32,
      }),
    )
    const random = new Uint8Array(128)
    crypto.getRandomValues(random)
    direct.channel.writeAndFlush(ByteBuf.wrap(random))
    await direct.channel.flushed()

    const wire = Uint8Array.from(direct.transport.written())
    expect<number | undefined>(wire[0]).toBe(CompressionCodec.uncompressedFlag)
    expect<Uint8Array>(wire.subarray(1)).toEqual(random)

    const receiver = new Harness(new CompressionCodec({ minBytes: 32 }))
    receiver.channel.receive(ByteBuf.wrap(wire), wire.length)
    const decoded = receiver.recorder.messages[0]
    expect<Uint8Array>(
      decoded instanceof ByteBuf ? decoded.toUint8Array() : new Uint8Array(0),
    ).toEqual(random)
  })
})
