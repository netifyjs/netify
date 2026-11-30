import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  FixedLengthFrameDecoder,
  LengthFieldBasedFrameDecoder,
  LineBasedFrameDecoder,
} from '../../../src/codec/index.ts'
import {
  InboundHandlerAdapter,
  type ChannelHandler,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * What a tap does with each frame
 */
type Use = (context: HandlerContext, frame: ByteBuf) => unknown

/**
 * Keeps every frame it sees and hands it to a callback
 * @class
 */
class Tap extends InboundHandlerAdapter {
  /**
   * Frames in arrival order
   */
  public readonly frames: ByteBuf[]

  /**
   * Run on each frame
   */
  private readonly use: Use

  /**
   * Starts with no frames
   * @param use run on each frame, does nothing by default
   */
  public constructor(use: Use = (): void => undefined) {
    super()
    this.frames = []
    this.use = use
  }

  /**
   * Notes the frame and runs the callback
   * @param context passed to the callback
   * @param message the frame
   */
  public override async channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (!(message instanceof ByteBuf)) return

    this.frames.push(message)
    await this.use(context, message)
  }
}

/**
 * A one byte length decoder
 * @param pooled whether frames come from the pool
 */
const decoder = (pooled = true): LengthFieldBasedFrameDecoder =>
  new LengthFieldBasedFrameDecoder({
    maxFrameLength: 64,
    lengthFieldLength: 1,
    initialBytesToStrip: 1,
    pooled,
  })

describe('Pooled frames', (): void => {
  test('reuses a frame nobody kept', async (): Promise<void> => {
    const decoders: ChannelHandler[] = [
      decoder(),
      new LineBasedFrameDecoder({ maxLength: 8 }),
      new FixedLengthFrameDecoder(2),
    ]

    for (const framer of decoders) {
      const tap = new Tap()
      await new Harness(framer, tap).feed([1, 10], [1, 10])

      expect<ByteBuf | undefined>(tap.frames[1]).toBe(tap.frames[0])
    }

    const fresh = new Tap()
    await new Harness(decoder(false), fresh).feed([1, 97], [1, 98])
    expect<ByteBuf | undefined>(fresh.frames[1]).not.toBe(fresh.frames[0])
  })

  test('holds frames that are retained or still in use', async (): Promise<void> => {
    const counts: number[] = []
    const waiter = new Tap(
      async (context: HandlerContext, frame: ByteBuf): Promise<void> => {
        await Bun.sleep(1)
        counts.push(frame.refCnt)
      },
    )
    const writer = new Tap((context: HandlerContext, frame: ByteBuf): void => {
      context.writeSync(frame)
    })

    await new Harness(decoder(), waiter).feed([1, 97, 1, 98])
    await new Harness(decoder(), writer).feed([1, 97], [1, 98])

    expect<number[]>(counts).toEqual([1, 1])
    expect<boolean | undefined>(writer.frames[0]?.pooled).toBe(false)
    expect<ByteBuf | undefined>(writer.frames[1]).not.toBe(writer.frames[0])

    const tap = new Tap((context: HandlerContext, frame: ByteBuf): ByteBuf =>
      frame.retain(),
    )
    const harness = new Harness(decoder(), tap)

    await harness.feed([1, 97], [1, 98])
    const texts = tap.frames.map((frame: ByteBuf): string => frame.toString())
    const released = tap.frames[0]?.release()
    await harness.feed([1, 99])

    expect<string[]>(texts).toEqual(['a', 'b'])
    expect<boolean | undefined>(released).toBe(true)
    expect<ByteBuf | undefined>(tap.frames[2]).toBe(tap.frames[0])
  })

  test('throws on a released frame when debugging', async (): Promise<void> => {
    ByteBuf.debugFrames = true
    const tap = new Tap()

    await new Harness(decoder(), tap).feed([1, 97], [1, 98])
    ByteBuf.debugFrames = false

    expect<ByteBuf | undefined>(tap.frames[1]).not.toBe(tap.frames[0])
    expect<() => string>((): string => tap.frames[0]?.toString() ?? '').toThrow(
      'Frame was released',
    )
  })
})
