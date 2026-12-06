import { describe, expect, test } from 'bun:test'

import type { HandlerContext } from '../../../src/channel/index.ts'
import {
  ChannelTrafficShapingHandler,
  GlobalTrafficShapingHandler,
} from '../../../src/handler/index.ts'
import { EchoHandler } from '../../fixtures/handlers/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * Waits for the recorder to see some messages
 * @param harness the rig to watch
 * @param count how many messages
 */
const arrived = async (harness: Harness, count: number): Promise<void> => {
  while (harness.recorder.messages.length < count) await Bun.sleep(5)
}

describe('ChannelTrafficShapingHandler', (): void => {
  test('pauses reads past the limit', async (): Promise<void> => {
    const harness = new Harness(
      new ChannelTrafficShapingHandler({ readLimit: 1000 }),
    )

    const start = performance.now()
    await harness.feed(new Uint8Array(1000), new Uint8Array(200), [1])

    expect<number>(harness.recorder.messages.length).toBe(2)
    expect<boolean>(harness.channel.isReadPaused).toBe(true)

    await arrived(harness, 3)

    expect<number>(performance.now() - start).toBeGreaterThanOrEqual(150)
    expect<boolean>(harness.channel.isReadPaused).toBe(false)
  })

  test('holds writes in order and sends each batch in one write', async (): Promise<void> => {
    const harness = new Harness(
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
      new EchoHandler(),
    )

    await harness.feed(new Uint8Array(1000).fill(1), Uint8Array.of(2, 3))
    await harness.channel.flushed()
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
        write: (context: HandlerContext, message: unknown): void => {
          seen.push(message)
          context.write(message)
        },
      },
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
    )
    const big = new Uint8Array(1100)
    const empty = new Uint8Array(0)
    const small = new Uint8Array(100)

    for (const message of [big, empty, small]) {
      watched.channel.writeAndFlush(message)
    }

    await Bun.sleep(150)
    const early = [...seen]
    const sent = watched.transport.written().length
    const writes = watched.transport.writes
    await Bun.sleep(100)

    expect<unknown[]>(early).toEqual([big, empty])
    expect<number>(sent).toBe(1100)
    expect<number>(writes).toBe(1)
    expect<unknown[]>(seen).toEqual([big, empty, small])
    expect<number>(watched.transport.written().length).toBe(1200)
  })

  test('drops held writes on close and sends them on removal', async (): Promise<void> => {
    const closing = new Harness(
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
    )
    const removing = new Harness(
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
    )

    const start = performance.now()
    closing.channel.writeAndFlush(new Uint8Array(5000))
    removing.channel.writeAndFlush(new Uint8Array(5000))
    await closing.channel.close()
    removing.channel.pipeline.remove('handler0')
    await removing.channel.flushed()

    expect<number>(closing.transport.written().length).toBe(0)
    expect<number>(removing.transport.written().length).toBe(5000)
    expect<number>(performance.now() - start).toBeLessThan(1000)
  })
})

describe('GlobalTrafficShapingHandler', (): void => {
  test('shares one limit between channels', async (): Promise<void> => {
    const shared = new GlobalTrafficShapingHandler({ readLimit: 1000 })
    const first = new Harness(shared)
    const second = new Harness(shared)

    await first.feed(new Uint8Array(1000))
    const start = performance.now()
    await second.feed(new Uint8Array(200), [1])
    await arrived(second, 2)

    expect<number>(performance.now() - start).toBeGreaterThanOrEqual(150)
  })
})
