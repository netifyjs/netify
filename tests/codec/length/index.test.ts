import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  EncoderError,
  LengthFieldBasedFrameDecoder,
  LengthFieldPrepender,
} from '../../../src/codec/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

describe('LengthFieldBasedFrameDecoder', (): void => {
  test('splits frames across reads', async (): Promise<void> => {
    const plain = new Harness(
      new LengthFieldBasedFrameDecoder({
        maxFrameLength: 64,
        lengthFieldLength: 2,
        initialBytesToStrip: 2,
      }),
    )
    const offset = new Harness(
      new LengthFieldBasedFrameDecoder({
        maxFrameLength: 64,
        lengthFieldOffset: 1,
        lengthFieldLength: 2,
        lengthAdjustment: 1,
        initialBytesToStrip: 3,
      }),
    )

    const joined = new Harness(
      new LengthFieldBasedFrameDecoder({
        maxFrameLength: 64,
        lengthFieldLength: 2,
        joinFrames: true,
      }),
    )
    const stripped = (): LengthFieldBasedFrameDecoder =>
      new LengthFieldBasedFrameDecoder({
        maxFrameLength: 64,
        lengthFieldLength: 2,
        initialBytesToStrip: 2,
        joinFrames: true,
      })

    await plain.feed([0, 3, 97], [98, 99, 0], [1, 100])
    await offset.feed([0xca, 0, 2, 0xfe], [1, 2])
    await joined.feed([0, 1, 97, 0, 2, 98, 99, 0, 1], [100, 0, 1, 101])

    expect<string[]>(plain.texts()).toEqual(['abc', 'd'])
    expect<number[][]>(offset.bytes()).toEqual([[0xfe, 1, 2]])
    expect<number[][]>(joined.bytes()).toEqual([
      [0, 1, 97, 0, 2, 98, 99],
      [0, 1, 100, 0, 1, 101],
    ])
    expect<() => LengthFieldBasedFrameDecoder>(stripped).toThrow(
      'Joined frames keep their header',
    )
  })

  test('refuses an oversized frame and fits its limits', async (): Promise<void> => {
    const harness = new Harness(
      new LengthFieldBasedFrameDecoder({
        maxFrameLength: 4,
        lengthFieldLength: 1,
        initialBytesToStrip: 1,
      }),
    )

    const wide = new Harness(
      new LengthFieldBasedFrameDecoder({
        maxFrameLength: 16,
        lengthFieldLength: 8,
        initialBytesToStrip: 8,
      }),
    )

    await harness.feed([9, 1, 2], [3, 4, 5, 6, 7, 8, 9, 1, 42])
    await wide.feed(Array<number>(8).fill(255), [0, 0, 0, 0, 0, 0, 0, 1, 42])

    expect<string[]>(harness.errors()).toEqual(['Frame is too large'])
    expect<number[][]>(harness.bytes()).toEqual([])
    expect<boolean>(harness.channel.isActive).toBe(false)
    expect<string[]>(wide.errors()).toEqual(['Frame is too large'])

    const exact = new Harness(
      new LengthFieldBasedFrameDecoder({
        maxFrameLength: 5,
        lengthFieldLength: 1,
        initialBytesToStrip: 1,
        maxCumulation: 5,
      }),
    )

    await exact.feed([4, 97, 98], [99, 100, 1, 101])

    expect<string[]>(exact.texts()).toEqual(['abcd', 'e'])
    expect<string[]>(exact.errors()).toEqual([])
    expect<() => LengthFieldBasedFrameDecoder>(
      (): LengthFieldBasedFrameDecoder =>
        new LengthFieldBasedFrameDecoder({
          maxFrameLength: 200,
          lengthFieldLength: 1,
          maxCumulation: 64,
        }),
    ).toThrow('Frame limit is above the buffer limit')
  })
})

describe('LengthFieldPrepender', (): void => {
  test('writes the length before the body', async (): Promise<void> => {
    const plain = new Harness(
      new LengthFieldPrepender({ lengthFieldLength: 2 }),
    )
    const adjusted = new Harness(
      new LengthFieldPrepender({
        lengthFieldLength: 1,
        lengthAdjustment: 1,
        lengthIncludesLengthFieldLength: true,
      }),
    )

    plain.channel.writeAndFlush(ByteBuf.fromString('abc'))
    adjusted.channel.writeAndFlush(Uint8Array.of(7))
    adjusted.channel.writeAndFlush(new Uint8Array(256))
    await Promise.all([plain.channel.flushed(), adjusted.channel.flushed()])
    const error = adjusted.recorder.errors[0]

    expect<number[]>(plain.transport.written()).toEqual([0, 3, 97, 98, 99])
    expect<number[]>(adjusted.transport.written()).toEqual([3, 7])
    expect<boolean>(error instanceof EncoderError).toBe(true)
    expect<string[]>(adjusted.errors()).toEqual(['Length is too large'])
  })
})
