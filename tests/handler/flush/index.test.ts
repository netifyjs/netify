import { describe, expect, test } from 'bun:test'

import type { HandlerContext } from '../../../src/channel/index.ts'
import { FlushConsolidationHandler } from '../../../src/handler/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * Counts flushes on their way to the socket
 * @class
 */
class FlushCounter {
  /**
   * Flushes so far
   */
  public count: number

  /**
   * Starts at zero
   */
  public constructor() {
    this.count = 0
  }

  /**
   * Bumps the count and lets it through
   * @param context where to pass the flush
   */
  public flush(context: HandlerContext): Promise<void> {
    this.count += 1
    return context.flush()
  }
}

describe('FlushConsolidationHandler', (): void => {
  test('holds flushes until the read completes without blocking it', async (): Promise<void> => {
    const counter = new FlushCounter()
    const harness = new Harness(counter, new FlushConsolidationHandler(), {
      /**
       * Replies and flushes on every read
       * @param context used to reply
       */
      channelRead: (context: HandlerContext): void => {
        void context.writeAndFlush(Uint8Array.of(1))
      },
    })
    await harness.ready

    await harness.channel.handleData(Uint8Array.of(9))
    await harness.channel.pipeline.fireChannelRead(Uint8Array.of(9))
    await harness.channel.pipeline.fireChannelRead(Uint8Array.of(9))
    await harness.channel.pipeline.fireChannelReadComplete()

    expect<number>(counter.count).toBe(2)
    expect<number[]>(harness.transport.written()).toEqual([1, 1, 1])

    const waiting = new Harness(new FlushConsolidationHandler(), {
      /**
       * Echoes and waits for the reply to go out
       * @param context used to reply
       * @param message what to echo
       */
      channelRead: async (
        context: HandlerContext,
        message: unknown,
      ): Promise<void> => {
        await context.writeAndFlush(message)
      },
    })
    await waiting.ready

    const outcome = await Promise.race<string>([
      waiting.feed('one', 'two').then((): string => 'read'),
      Bun.sleep(200).then((): string => 'stuck'),
    ])

    expect<string>(outcome).toBe('read')
    expect<string>(waiting.transport.text()).toBe('onetwo')
  })

  test('merges flushes outside a read when asked', async (): Promise<void> => {
    const counter = new FlushCounter()
    const harness = new Harness(
      counter,
      new FlushConsolidationHandler({ consolidateWhenNoReadInProgress: true }),
    )
    await harness.ready

    await Promise.all(
      [1, 2, 3].map((value: number): Promise<void> =>
        harness.channel.writeAndFlush(Uint8Array.of(value)),
      ),
    )

    expect<number>(counter.count).toBe(1)
    expect<number[]>(harness.transport.written()).toEqual([1, 2, 3])
  })
})
