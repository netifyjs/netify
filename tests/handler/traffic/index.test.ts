import { describe, expect, test } from 'bun:test'

import {
  Channel,
  type DuplexHandler,
  type HandlerContext,
  QueueFullError,
} from '../../../src/channel/index.ts'
import {
  ChannelTrafficShapingHandler,
  GlobalTrafficShapingHandler,
} from '../../../src/handler/index.ts'
import { EchoHandler } from '../../fixtures/handlers/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'
import { FakeTransport } from '../../fixtures/transport/index.ts'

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
  })

  test('holds writes in order and sends each batch in one write', async (): Promise<void> => {
    const harness = new Harness(
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
      new EchoHandler(),
    )

    await harness.feed(new Uint8Array(1000).fill(1), Uint8Array.of(2, 3))
    await Bun.sleep(0)
    const early = harness.transport.written().length
    await harness.channel.flushed()

    expect<number>(early).toBe(1000)
    expect<number[]>(harness.transport.written().slice(-2)).toEqual([2, 3])

    const shaped = new Harness(
      new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
    )
    for (const size of [1100, 0, 100]) {
      shaped.channel.writeAndFlush(new Uint8Array(size))
    }

    await Bun.sleep(150)
    const sent = shaped.transport.written().length
    const writes = shaped.transport.writes
    const waiting = shaped.channel.pendingBytes
    await Bun.sleep(100)

    expect<number[]>([sent, writes, waiting]).toEqual([1100, 1, 100])
    expect<number>(shaped.transport.written().length).toBe(1200)
  })

  test('counts held writes as queued and leaves encoders writing in place', async (): Promise<void> => {
    const logger = new MemoryLogger()
    const channel = new Channel(new FakeTransport(), {
      /**
       * Keeps logs out of the test output
       */
      logger,
      /**
       * Unwritable past 1000 queued bytes
       */
      highWaterMark: 1000,
      /**
       * Writable again below 500
       */
      lowWaterMark: 500,
      /**
       * Refuses past 3000
       */
      maxPendingBytes: 3000,
    })
    const errors: unknown[] = []
    let inPlace = false
    channel.pipeline
      .addLast<ChannelTrafficShapingHandler>(
        'shaper',
        new ChannelTrafficShapingHandler({ writeLimit: 1000 }),
      )
      .addLast<DuplexHandler>('probe', {
        /**
         * Notes whether writes from here land in the staging slab
         * @param context its slot
         */
        channelActive: (context: HandlerContext): void => {
          inPlace = context.writesToSocket
        },
        /**
         * Keeps what went wrong
         * @param _context unused
         * @param error what reached it
         */
        exceptionCaught: (_context: HandlerContext, error: unknown): void => {
          errors.push(error)
        },
      })
    channel.activate()

    channel.writeAndFlush(new Uint8Array(1000))
    channel.writeAndFlush(new Uint8Array(600))
    const pending = channel.pendingBytes
    const writable = channel.isWritable
    await channel.writable()
    channel.writeAndFlush(new Uint8Array(3001))
    await channel.closed

    expect<boolean>(inPlace).toBe(true)
    expect<number>(pending).toBe(1600)
    expect<boolean>(writable).toBe(false)
    expect<unknown[]>(errors).toEqual([new QueueFullError()])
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
    await closing.channel.abort()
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
