import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  InboundHandlerAdapter,
  type ChannelHandler,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import {
  ByteToMessageDecoder,
  DecoderError,
  LengthFieldBasedFrameDecoder,
  LineBasedFrameDecoder,
} from '../../../src/codec/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * What a spy does with the first frame it gets
 */
type Use = (context: HandlerContext, frame: ByteBuf) => unknown

/**
 * Notes each frame's text and runs a callback on the first one
 * @class
 */
class Spy extends InboundHandlerAdapter {
  /**
   * Frame texts in arrival order
   */
  public readonly texts: string[]

  /**
   * Run on the first frame
   */
  private readonly use: Use

  /**
   * Starts with nothing seen
   * @param use run on the first frame
   */
  public constructor(use: Use) {
    super()
    this.texts = []
    this.use = use
  }

  /**
   * Notes the frame and runs the callback if it's the first
   * @param context passed to the callback
   * @param message the frame
   */
  public override async channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (!(message instanceof ByteBuf)) return

    this.texts.push(message.toString())
    if (this.texts.length === 1) await this.use(context, message)
  }
}

/**
 * A one byte length decoder
 * @param pooled whether frames come from the pool
 */
const lengths = (pooled = true): LengthFieldBasedFrameDecoder =>
  new LengthFieldBasedFrameDecoder({
    maxFrameLength: 64,
    lengthFieldLength: 1,
    initialBytesToStrip: 1,
    pooled,
  })

/**
 * The frame X with its length in front
 */
const extra = (): ByteBuf => ByteBuf.wrap(Uint8Array.of(1, 88))

/**
 * Cuts fixed size frames and flushes a short one at the end
 * @class
 */
class SizeDecoder extends ByteToMessageDecoder {
  /**
   * Bytes per frame
   */
  private readonly size: number

  /**
   * Sets the frame size and buffer cap
   * @param size bytes per frame
   * @param maxCumulation most bytes it'll hold
   */
  public constructor(size: number, maxCumulation = 1024) {
    super({ maxCumulation })
    this.size = size
  }

  /**
   * Takes a frame once there's enough
   * @param context unused
   * @param input bytes so far
   * @param out frames go here
   */
  protected decode(
    context: HandlerContext,
    input: ByteBuf,
    out: unknown[],
  ): void {
    if (input.isReadable(this.size)) out.push(input.readSlice(this.size))
  }

  /**
   * Lets whatever is left go out too
   * @param context handed to decode
   * @param input the tail
   * @param out frames go here
   */
  protected override decodeLast(
    context: HandlerContext,
    input: ByteBuf,
    out: unknown[],
  ): void {
    this.decode(context, input, out)
    if (input.isReadable()) out.push(input.readSlice(input.readableBytes))
  }
}

/**
 * Gets one frame out then falls over
 * @class
 */
class BrokenDecoder extends ByteToMessageDecoder {
  /**
   * Pushes a byte, then throws
   * @param context unused
   * @param input bytes so far
   * @param out gets the one frame
   */
  protected decode(
    context: HandlerContext,
    input: ByteBuf,
    out: unknown[],
  ): void {
    out.push(input.readSlice(1))
    throw new TypeError('Broken')
  }
}

describe('ByteToMessageDecoder', (): void => {
  test('splits frames across reads and from another decoder', async (): Promise<void> => {
    const harness = new Harness(new SizeDecoder(2))

    await harness.feed('a', 'bcd', 'e')
    await harness.channel.close()
    await harness.channel.closed

    expect<string[]>(harness.texts()).toEqual(['ab', 'cd', 'e'])
    expect<string | undefined>(harness.recorder.events.at(-1)).toBe(
      'end:inactive',
    )

    for (const pooled of [true, false]) {
      const chained = new Harness(
        lengths(pooled),
        new LineBasedFrameDecoder({ maxLength: 16 }),
      )

      await chained.feed([3, 104, 101, 108, 3, 108, 111, 10])

      expect<string[]>(chained.texts()).toEqual(['hello'])
      expect<string[]>(chained.errors()).toEqual([])
    }
  })

  test('passes leftovers on when removed or replaced', async (): Promise<void> => {
    const harness = new Harness(new SizeDecoder(2))

    await harness.feed('abc')
    harness.channel.pipeline.remove<ChannelHandler>('handler0')

    expect<string[]>(harness.texts()).toEqual(['ab', 'c'])

    const held: number[] = []
    const spy = new Spy(
      async (context: HandlerContext, frame: ByteBuf): Promise<void> => {
        context.pipeline.replace<LineBasedFrameDecoder>(
          'handler0',
          'lines',
          new LineBasedFrameDecoder({ maxLength: 16 }),
        )
        await Bun.sleep(1)
        held.push(frame.refCnt)
      },
    )

    await new Harness(lengths(), spy).feed([1, 65, 2, 104, 10, 2, 105, 10])

    expect<number[]>(held).toEqual([1])
    expect<string[]>(spy.texts).toEqual(['A', '\u0002h', '\u0002i'])
  })

  test('reports errors and keeps going', async (): Promise<void> => {
    const broken = new Harness(new BrokenDecoder())
    const greedy = new Harness(new SizeDecoder(100, 4))

    await broken.feed('ab')
    await greedy.feed('abc', 'def')

    expect<string[]>(broken.texts()).toEqual(['a', 'b'])
    expect<string[]>(broken.errors()).toEqual([
      'Decoding failed',
      'Decoding failed',
    ])
    expect<boolean>(broken.recorder.errors[0] instanceof DecoderError).toBe(
      true,
    )
    expect<string[]>(greedy.errors()).toEqual(['Buffer is full'])
    expect<() => SizeDecoder>(
      (): SizeDecoder => new SizeDecoder(1, 2 ** 30),
    ).toThrow('Buffer limit is too large')
  })

  test('decodes bytes fed in mid read after the rest', async (): Promise<void> => {
    const now = new Spy((context: HandlerContext): void => {
      void context.pipeline.fireChannelRead(extra())
    })
    const later = new Spy(async (context: HandlerContext): Promise<void> => {
      await Bun.sleep(1)
      await context.pipeline.fireChannelRead(extra())
    })

    for (const spy of [now, later]) {
      await new Harness(lengths(), spy).feed([1, 65, 1, 66, 1, 67])

      expect<string[]>(spy.texts).toEqual(['A', 'B', 'C', 'X'])
    }
  })
})
