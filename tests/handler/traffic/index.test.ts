import { describe, expect, test } from 'bun:test'

import { ByteBuf, ByteBufPool } from '../../../src/buffer/index.ts'
import {
  Channel,
  type DuplexHandler,
  type HandlerContext,
  QueueFullError,
} from '../../../src/channel/index.ts'
import {
  BinaryWebSocketFrame,
  TextWebSocketFrame,
} from '../../../src/codec/index.ts'
import { DatagramPacket } from '../../../src/udp/index.ts'
import {
  ChannelTrafficShapingHandler,
  GlobalTrafficShapingHandler,
  ShapedOutbound,
  TokenBucket,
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

    const last = new Uint8Array(100).fill(2).with(-1, 3)
    await harness.feed(new Uint8Array(1000).fill(1), last)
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

  test('accounts zero-byte writes toward the cap and copies held pooled packets and frames', (): void => {
    const delivered: unknown[] = []
    const failures: Error[] = []
    const shaped = new ShapedOutbound(
      {
        isWritable: true,
        pendingBytes: 0,
        writtenBytes: 0,
        stagingBuffer: new Uint8Array(0),
        write: (message: unknown): void => {
          delivered.push(message)
        },
        reserve: (): number => -1,
        commit: (): void => undefined,
        flush: (): void => undefined,
        send: (): void => undefined,
        drain: (): void => undefined,
        flushed: (): Promise<void> => Promise.resolve(),
        reading: (): void => undefined,
        fail: (): void => undefined,
      },
      {
        highWaterMark: 1000,
        lowWaterMark: 500,
        maxPendingBytes: 120,
        flushDelay: 0,
      },
      {
        writability: (): void => undefined,
        failed: (error: Error): void => {
          failures.push(error)
        },
      },
      new TokenBucket(100),
      20,
      (): void => undefined,
    )

    const pool = new ByteBufPool(0)
    const packet = new DatagramPacket(ByteBuf.forPool(pool))
    DatagramPacket.wrapInto(
      Uint8Array.of(1, 2, 3),
      { hostname: '127.0.0.1', port: 1 },
      packet,
    )
    const binary = new BinaryWebSocketFrame(ByteBuf.forPool(pool))
    ByteBuf.wrapInto(Uint8Array.of(4, 5), binary.content)
    const text = new TextWebSocketFrame('')
    TextWebSocketFrame.wrapInto('first', 5, text)

    shaped.write(new Uint8Array(110))
    shaped.write(packet)
    shaped.write(binary)
    shaped.write(text)
    for (let index = 0; index < 10; index++) shaped.write(new Uint8Array(0))

    DatagramPacket.wrapInto(
      Uint8Array.of(9, 9, 9),
      { hostname: '127.0.0.1', port: 2 },
      packet,
    )
    ByteBuf.wrapInto(Uint8Array.of(8, 8), binary.content)
    TextWebSocketFrame.wrapInto('second', 6, text)

    expect<boolean>(failures[0] instanceof QueueFullError).toBe(true)
    shaped.stop()

    const heldPacket = delivered[1]
    const heldBinary = delivered[2]
    const heldText = delivered[3]
    expect<number[]>(
      heldPacket instanceof DatagramPacket
        ? [...heldPacket.content.toUint8Array()]
        : [],
    ).toEqual([1, 2, 3])
    expect<number[]>(
      heldBinary instanceof BinaryWebSocketFrame
        ? [...heldBinary.content.toUint8Array()]
        : [],
    ).toEqual([4, 5])
    expect<string>(
      heldText instanceof TextWebSocketFrame ? heldText.text() : '',
    ).toBe('first')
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
