import { describe, expect, test } from 'bun:test'

import type { HandlerContext } from '../../../src/channel/index.ts'
import { IdleStateEvent, IdleStateHandler } from '../../../src/handler/index.ts'
import { EchoHandler } from '../../fixtures/handlers/index.ts'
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

    const stuck: IdleStateEvent[] = []
    const flowing: IdleStateEvent[] = []
    const watch = (events: IdleStateEvent[]): Harness =>
      new Harness(new IdleStateHandler({ writerIdle: 20 }), {
        /**
         * Keeps idle events, drops the rest
         * @param context not used
         * @param event whatever was fired
         */
        userEventTriggered: (context: HandlerContext, event: unknown): void => {
          if (event instanceof IdleStateEvent) events.push(event)
        },
      })
    const unflushed = watch(stuck)
    const flushed = watch(flowing)

    const writing = setInterval((): void => {
      unflushed.channel.write(Uint8Array.of(1))
      flushed.channel.writeAndFlush(Uint8Array.of(1))
    }, 5)
    await Bun.sleep(60)
    clearInterval(writing)
    expect<number>(unflushed.transport.written().length).toBe(0)
    await Promise.all([unflushed.channel.close(), flushed.channel.close()])

    expect<number>(stuck.length).toBeGreaterThan(0)
    expect<IdleStateEvent[]>(flowing).toEqual([])

    for (const timeout of [Number.NaN, Number.POSITIVE_INFINITY, 2 ** 31]) {
      expect<() => IdleStateHandler>(
        (): IdleStateHandler => new IdleStateHandler({ allIdle: timeout }),
      ).toThrow('Timeout is invalid')
    }

    const readEvents: IdleStateEvent[] = []
    const echoIdle = new Harness(
      new IdleStateHandler({ writerIdle: 30 }),
      new EchoHandler(),
      {
        /**
         * Collects idle events
         * @param _context unused
         * @param event user event
         */
        userEventTriggered: (
          _context: HandlerContext,
          event: unknown,
        ): void => {
          if (event instanceof IdleStateEvent) readEvents.push(event)
        },
      },
    )
    for (let step = 0; step < 6; step++) {
      await Bun.sleep(10)
      await echoIdle.feed(Uint8Array.of(step))
    }

    await echoIdle.channel.close()
    expect<IdleStateEvent[]>(readEvents).toEqual([])

    const readerOnly = new Harness(new IdleStateHandler({ readerIdle: 100 }))
    let flushedCalls = 0
    const originalFlushed = readerOnly.channel.flushed.bind(readerOnly.channel)
    readerOnly.channel.flushed = (): Promise<void> => {
      flushedCalls += 1
      return originalFlushed()
    }
    readerOnly.channel.writeAndFlush(Uint8Array.of(1, 2, 3))
    await originalFlushed()
    expect<number>(flushedCalls).toBe(0)
    await readerOnly.channel.close()
  })
})
