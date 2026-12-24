import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  InboundHandlerAdapter,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import {
  LengthFieldBasedFrameDecoder,
  LengthFieldPrepender,
} from '../../../src/codec/index.ts'
import { EncoderError } from '../../../src/error/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * Echoes frames back through the pipeline without retaining them
 * @class
 */
class EchoFrameHandler extends InboundHandlerAdapter {
  /**
   * Sends every decoded frame straight back
   * @param context pipeline slot
   * @param message decoded frame
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    context.write(message)
  }

  /**
   * Flushes all echoed frames at the end of each read
   * @param context pipeline slot
   */
  public override channelReadComplete(context: HandlerContext): void {
    context.flush()
  }
}

/**
 * Closes or aborts the channel after receiving the first frame
 * @class
 */
class CloseOnFirstHandler extends InboundHandlerAdapter {
  /**
   * Decoded payloads observed in arrival order
   */
  public readonly received: string[]

  /**
   * Close mode applied on the first frame
   */
  private readonly mode: 'close' | 'abort' | 'closePending'

  /**
   * @param mode close mode applied on the first frame
   */
  public constructor(mode: 'close' | 'abort' | 'closePending') {
    super()
    this.received = []
    this.mode = mode
  }

  /**
   * Records each frame and closes on the first
   * @param context pipeline slot
   * @param message decoded frame
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!(message instanceof ByteBuf)) return

    this.received.push(message.toString())
    if (this.received.length > 1) return

    if (this.mode === 'abort') {
      void context.channel.abort()
      return
    }

    if (this.mode === 'closePending') {
      context.channel.writeAndFlush(Uint8Array.of(9, 9, 9, 9))
    }

    void context.close()
  }
}

/**
 * Encodes a string with a 4-byte big-endian length prefix
 * @param text payload text
 */
const frame4 = (text: string): Uint8Array => {
  const body = new TextEncoder().encode(text)
  const out = new Uint8Array(4 + body.length)
  out[0] = body.length >>> 24
  out[1] = (body.length >>> 16) & 0xff
  out[2] = (body.length >>> 8) & 0xff
  out[3] = body.length & 0xff
  out.set(body, 4)
  return out
}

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

  test('stops direct pipelined delivery after close or abort', async (): Promise<void> => {
    for (const width of [4, 1] as const) {
      for (const mode of ['close', 'abort', 'closePending'] as const) {
        const stopper = new CloseOnFirstHandler(mode)
        const harness = new Harness(
          new LengthFieldBasedFrameDecoder({
            maxFrameLength: 1024,
            lengthFieldLength: width,
            initialBytesToStrip: width,
          }),
          stopper,
        )
        if (mode === 'closePending') harness.transport.budget = 0

        const chunk =
          width === 4
            ? Uint8Array.from([
                ...frame4('one'),
                ...frame4('two'),
                ...frame4('three'),
              ])
            : Uint8Array.of(3, 111, 110, 101, 3, 116, 119, 111)

        await harness.feed(chunk.subarray(0, 2), chunk.subarray(2))
        if (mode === 'closePending') {
          harness.transport.budget = Number.POSITIVE_INFINITY
          harness.channel.drained()
        }

        await harness.channel.closed

        expect<string[]>(stopper.received).toEqual(['one'])
      }
    }
  })

  test('echoes straddling 4-byte frames across repeated reads with byte-identical output', async (): Promise<void> => {
    const frames: Uint8Array[] = []
    let total = 0
    for (let index = 0; index < 80; index++) {
      const encoded = frame4(
        `payload-${String(index).padStart(4, '0')}-${'x'.repeat(index % 17)}`,
      )
      frames.push(encoded)
      total += encoded.length
    }

    const stream = new Uint8Array(total)
    let cursor = 0
    for (const encoded of frames) {
      stream.set(encoded, cursor)
      cursor += encoded.length
    }

    const harness = new Harness(
      new LengthFieldBasedFrameDecoder({
        maxFrameLength: 4096,
        lengthFieldLength: 4,
        initialBytesToStrip: 4,
      }),
      new LengthFieldPrepender({ lengthFieldLength: 4 }),
      new EchoFrameHandler(),
    )

    const chunkSize = 73
    for (let offset = 0; offset < stream.length; offset += chunkSize) {
      await harness.feed(stream.subarray(offset, offset + chunkSize))
    }

    await harness.channel.flushed()

    expect<number[]>(harness.transport.written()).toEqual([...stream])
    expect<string[]>(harness.errors()).toEqual([])

    const retained = new Harness(
      new LengthFieldBasedFrameDecoder({
        maxFrameLength: 4096,
        lengthFieldLength: 4,
        initialBytesToStrip: 4,
      }),
    )
    for (let offset = 0; offset < stream.length; offset += chunkSize) {
      await retained.feed(stream.subarray(offset, offset + chunkSize))
    }

    expect<number>(retained.texts().length).toBe(80)
    expect<string | undefined>(retained.texts()[0]).toBe('payload-0000-')
    expect<string | undefined>(retained.texts()[79]).toBe(
      `payload-0079-${'x'.repeat(79 % 17)}`,
    )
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
