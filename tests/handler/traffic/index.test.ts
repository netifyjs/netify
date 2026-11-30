import { describe, expect, test } from 'bun:test'

import type { HandlerContext } from '../../../src/channel/index.ts'
import {
  ChannelTrafficShapingHandler,
  GlobalTrafficShapingHandler,
} from '../../../src/handler/index.ts'
import { EchoHandler } from '../../fixtures/handlers/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'
import { caught } from '../../fixtures/rejection/index.ts'

describe('ChannelTrafficShapingHandler', (): void => {
  test('slows reads past the limit', async (): Promise<void> => {
    const harness = new Harness(
      new ChannelTrafficShapingHandler({ readLimit: 1000 }),
      new EchoHandler(),
    )
    await harness.ready

    const start = performance.now()
    await harness.feed(new Uint8Array(1000), new Uint8Array(200))

    expect<number>(performance.now() - start).toBeGreaterThanOrEqual(150)
    expect<number>(harness.transport.written().length).toBe(1200)
  })

  test('slows writes and keeps their order', async (): Promise<void> => {
    const harness = new Harness(
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
      new EchoHandler(),
    )
    await harness.ready

    await harness.feed(new Uint8Array(1000).fill(1), Uint8Array.of(2, 3))
    expect<number>(harness.transport.written().length).toBe(1000)

    await Bun.sleep(50)
    expect<number[]>(harness.transport.written().slice(-2)).toEqual([2, 3])

    const seen: unknown[] = []
    const watched = new Harness(
      {
        /**
         * Keeps what reaches the socket side
         * @param context where the write carries on
         * @param message what got through
         */
        write: (context: HandlerContext, message: unknown): Promise<void> => {
          seen.push(message)
          return context.write(message)
        },
      },
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
    )
    const big = new Uint8Array(1100)
    const empty = new Uint8Array(0)
    const small = new Uint8Array(100)
    await watched.ready

    for (const message of [big, empty, small]) {
      void watched.channel.writeAndFlush(message)
    }

    await Bun.sleep(150)
    const early = [...seen]
    const sent = watched.transport.written().length
    await Bun.sleep(100)

    expect<unknown[]>(early).toEqual([big, empty])
    expect<number>(sent).toBe(1100)
    expect<unknown[]>(seen).toEqual([big, empty, small])
    expect<number>(watched.transport.written().length).toBe(1200)
  })

  test('settles held writes on close and removal', async (): Promise<void> => {
    const closing = new Harness(
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
    )
    const removing = new Harness(
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
    )
    await Promise.all([closing.ready, removing.ready])

    const start = performance.now()
    const failed = caught(closing.channel.writeAndFlush(new Uint8Array(5000)))
    const kept = removing.channel.writeAndFlush(new Uint8Array(5000))
    await closing.channel.close()
    removing.channel.pipeline.remove<ChannelTrafficShapingHandler>('handler0')
    await kept

    expect<string>((await failed).message).toBe('Channel is closed')
    expect<number>(removing.transport.written().length).toBe(5000)
    expect<number>(performance.now() - start).toBeLessThan(1000)
  })
})

describe('GlobalTrafficShapingHandler', (): void => {
  test('shares one limit between channels', async (): Promise<void> => {
    const shared = new GlobalTrafficShapingHandler({ readLimit: 1000 })
    const first = new Harness(shared, new EchoHandler())
    const second = new Harness(shared, new EchoHandler())
    await Promise.all([first.ready, second.ready])

    await first.feed(new Uint8Array(1000))
    const start = performance.now()
    await second.feed(new Uint8Array(200))

    expect<number>(performance.now() - start).toBeGreaterThanOrEqual(150)
  })
})
