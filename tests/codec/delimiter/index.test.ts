import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import type { HandlerContext } from '../../../src/channel/context/index.ts'
import { InboundHandlerAdapter } from '../../../src/channel/handler/inbound/index.ts'
import { DelimiterBasedFrameDecoder } from '../../../src/codec/delimiter/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * Retains every delivered ByteBuf without releasing it inline
 * @class
 */
class RetainingCollector extends InboundHandlerAdapter<ByteBuf> {
  /**
   * Retained frame buffers in arrival order
   */
  public readonly retained: ByteBuf[]

  /**
   * Sets up an empty collector
   */
  public constructor() {
    super()

    this.retained = []
  }

  /**
   * Keeps the delivered frame alive past the decode loop
   * @param _context pipeline slot
   * @param message decoded frame slice
   */
  public override channelRead(
    _context: HandlerContext,
    message: ByteBuf,
  ): void {
    message.retain()
    this.retained.push(message)
  }
}

describe('DelimiterBasedFrameDecoder direct delivery', (): void => {
  test('preserves retained single-byte and line frames across cumulation reuse', async (): Promise<void> => {
    const nulCollector = new RetainingCollector()
    const nulHarness = new Harness(
      new DelimiterBasedFrameDecoder({
        /**
         * Cap per frame
         */
        maxFrameLength: 64,
        /**
         * Single NUL byte delimiter
         */
        delimiters: DelimiterBasedFrameDecoder.nulDelimiter,
      }),
      nulCollector,
    )
    const lineCollector = new RetainingCollector()
    const lineHarness = new Harness(
      new DelimiterBasedFrameDecoder({
        /**
         * Cap per line
         */
        maxFrameLength: 64,
        /**
         * CRLF and LF line delimiters
         */
        delimiters: DelimiterBasedFrameDecoder.lineDelimiter,
      }),
      lineCollector,
    )

    await nulHarness.feed('first\0partial')
    await nulHarness.feed('-end\0')
    await nulHarness.feed('OVERWRITTEN\0')

    await lineHarness.feed('alpha\r\nbeta')
    await lineHarness.feed('\ngamma\r\n')
    await lineHarness.feed('OVERWRITTEN\r\n')

    expect<string[]>(
      nulCollector.retained.map((frame: ByteBuf): string => frame.toString()),
    ).toEqual(['first', 'partial-end', 'OVERWRITTEN'])
    expect<string[]>(
      lineCollector.retained.map((frame: ByteBuf): string => frame.toString()),
    ).toEqual(['alpha', 'beta', 'gamma', 'OVERWRITTEN'])

    for (const frame of [...nulCollector.retained, ...lineCollector.retained]) {
      frame.release()
    }
  })

  test('decodes single-byte and line frames from offset ByteBuf slices', (): void => {
    const nulHarness = new Harness(
      new DelimiterBasedFrameDecoder({
        /**
         * Cap per frame
         */
        maxFrameLength: 64,
        /**
         * Single NUL byte delimiter
         */
        delimiters: DelimiterBasedFrameDecoder.nulDelimiter,
      }),
    )
    const lineHarness = new Harness(
      new DelimiterBasedFrameDecoder({
        /**
         * Cap per line
         */
        maxFrameLength: 64,
        /**
         * CRLF and LF line delimiters
         */
        delimiters: DelimiterBasedFrameDecoder.lineDelimiter,
      }),
    )

    const nulRaw = ByteBuf.wrap(new TextEncoder().encode('xxxxone\0two\0'))
    const lineRaw = ByteBuf.wrap(new TextEncoder().encode('xxxxa\r\nb\n'))
    nulHarness.channel.pipeline.fireChannelRead(nulRaw.slice(4, 8))
    lineHarness.channel.pipeline.fireChannelRead(lineRaw.slice(4, 5))

    expect<string[]>(nulHarness.texts()).toEqual(['one', 'two'])
    expect<string[]>(lineHarness.texts()).toEqual(['a', 'b'])
  })
})
