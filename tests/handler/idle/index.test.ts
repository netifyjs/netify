import { describe, expect, test } from 'bun:test'

import type { HandlerContext } from '../../../src/channel/index.ts'
import { IdleStateEvent, IdleStateHandler } from '../../../src/handler/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * Harness that keeps the idle events it sees
 * @param timeout reader idle time in milliseconds
 * @param events list to push onto
 */
const createHarness = (timeout: number, events: IdleStateEvent[]): Harness =>
  new Harness(new IdleStateHandler({ readerIdle: timeout }), {
    /**
     * Keeps idle events, drops the rest
     * @param context not used
     * @param event whatever was fired
     */
    userEventTriggered: (context: HandlerContext, event: unknown): void => {
      if (event instanceof IdleStateEvent) events.push(event)
    },
  })

describe('IdleStateHandler', (): void => {
  test('fires idle events only when nothing moves', async (): Promise<void> => {
    const idle: IdleStateEvent[] = []
    const busy: IdleStateEvent[] = []
    const quiet = createHarness(20, idle)
    const chatty = createHarness(40, busy)

    for (let round = 0; round < 7; round++) {
      await Bun.sleep(10)
      await chatty.feed([1])
    }

    await Promise.all([quiet.channel.close(), chatty.channel.close()])

    expect<string[]>(
      idle
        .slice(0, 2)
        .map(
          (event: IdleStateEvent): string =>
            `${event.state}:${String(event.first)}`,
        ),
    ).toEqual(['reader:true', 'reader:false'])
    expect<IdleStateEvent[]>(busy).toEqual([])

    const slow: IdleStateEvent[] = []
    const stuck: IdleStateEvent[] = []
    const reader = new Harness(new IdleStateHandler({ readerIdle: 30 }), {
      /**
       * Takes longer than the timeout
       */
      channelRead: async (): Promise<void> => {
        await Bun.sleep(50)
      },
      /**
       * Keeps idle events, drops the rest
       * @param context not used
       * @param event whatever was fired
       */
      userEventTriggered: (context: HandlerContext, event: unknown): void => {
        if (event instanceof IdleStateEvent) slow.push(event)
      },
    })
    const writer = new Harness(new IdleStateHandler({ writerIdle: 20 }), {
      /**
       * Keeps idle events, drops the rest
       * @param context not used
       * @param event whatever was fired
       */
      userEventTriggered: (context: HandlerContext, event: unknown): void => {
        if (event instanceof IdleStateEvent) stuck.push(event)
      },
    })
    await writer.ready

    const writing = setInterval((): void => {
      writer.channel.writeSync(Uint8Array.of(1))
    }, 5)
    await reader.feed([1], [2])
    clearInterval(writing)
    expect<number>(writer.transport.written().length).toBe(0)
    await Promise.all([reader.channel.close(), writer.channel.close()])

    expect<IdleStateEvent[]>(slow).toEqual([])
    expect<number>(stuck.length).toBeGreaterThan(0)

    for (const timeout of [Number.NaN, Number.POSITIVE_INFINITY, 2 ** 31]) {
      expect<() => IdleStateHandler>(
        (): IdleStateHandler => new IdleStateHandler({ allIdle: timeout }),
      ).toThrow('Timeout is invalid')
    }
  })
})
