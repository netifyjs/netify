import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../src/buffer/index.ts'
import {
  Channel,
  type HandlerContext,
  type InboundHandler,
  type OutboundHandler,
  QueueFullError,
} from '../../src/channel/index.ts'
import { MemoryLogger } from '../fixtures/logger/index.ts'
import { Recorder } from '../fixtures/recorder/index.ts'
import { caught } from '../fixtures/rejection/index.ts'
import { FakeTransport } from '../fixtures/transport/index.ts'

/**
 * Fake socket with range writes
 * @class
 */
class RangeTransport extends FakeTransport {
  /**
   * Bytes taken by each range write
   */
  public readonly ranges: number[]

  /**
   * Starts with no writes
   * @param budget bytes it accepts before pushing back
   */
  public constructor(budget = Number.POSITIVE_INFINITY) {
    super(budget)

    this.ranges = []
  }

  /**
   * Takes part of a buffer
   * @param bytes the whole buffer
   * @param offset where the part starts
   * @param length bytes in the part
   */
  public writeRange(bytes: Uint8Array, offset: number, length: number): number {
    const written = this.write(bytes.subarray(offset, offset + length))

    this.ranges.push(written)
    return written
  }
}

/**
 * Channel on a fake socket with small water marks
 * @param transport fake socket to write into
 */
const createChannel = (transport: FakeTransport): Channel =>
  new Channel(transport, {
    /**
     * Keeps logs out of the test output
     */
    logger: new MemoryLogger(),
    /**
     * Unwritable above this
     */
    highWaterMark: 4,
    /**
     * Writable again below this
     */
    lowWaterMark: 2,
    /**
     * Writes past this get refused
     */
    maxPendingBytes: 64,
  })

describe('Channel', (): void => {
  test('holds writes until a flush or a commit', async (): Promise<void> => {
    const transport = new FakeTransport()
    const channel = createChannel(transport)
    await channel.activate()

    const write = channel.write(ByteBuf.wrap(Uint8Array.of(1, 2)))
    channel.writeSync(Uint8Array.of(3))
    const held = transport.written()
    void channel.flush()
    await write
    await channel.close()
    channel.writeAndFlushSync(Uint8Array.of(4))

    expect<number[]>(held).toEqual([])
    expect<number[]>(transport.written()).toEqual([1, 2, 3])
    expect<number>(channel.pendingBytes).toBe(0)

    const staging = new FakeTransport()
    const eager = createChannel(staging)
    eager.pipeline.addLast<InboundHandler>('eager', {
      /**
       * Flushes as soon as the channel fills up
       * @param context used to flush
       */
      channelWritabilityChanged: (context: HandlerContext): void => {
        if (!context.channel.isWritable) void context.flush()
      },
    })
    await eager.activate()

    const offset = eager.reserve(6)
    const reserved = staging.written()
    eager.stagingBuffer.fill(7, offset, offset + 6)
    eager.commitStaged()
    await Bun.sleep(0)

    expect<number[]>(reserved).toEqual([])
    expect<number[]>(staging.written()).toEqual([7, 7, 7, 7, 7, 7])
  })

  test('sends a turn of flushes in one write', async (): Promise<void> => {
    const transport = new RangeTransport()
    const channel = createChannel(transport)
    channel.pipeline.addLast<InboundHandler>('echo', {
      /**
       * Flushes every byte back on its own
       * @param context used to reply
       * @param message bytes that came in
       */
      channelRead: (context: HandlerContext, message: unknown): void => {
        if (!(message instanceof ByteBuf)) return

        while (message.isReadable()) {
          context.writeAndFlushSync(Uint8Array.of(message.readUint8()))
        }
      },
    })
    await channel.activate()

    for (const byte of [1, 2, 3]) channel.writeAndFlushSync(Uint8Array.of(byte))
    const held = [...transport.ranges]
    await Bun.sleep(0)
    const turn = [...transport.ranges]
    void channel.handleData(Uint8Array.of(4, 5))
    const read = [...transport.ranges]
    channel.writeAndFlushSync(Uint8Array.of(6))
    await channel.close()

    expect<number[]>(held).toEqual([])
    expect<number[]>(turn).toEqual([3])
    expect<number[]>(read).toEqual([3, 2])
    expect<number[]>(transport.written()).toEqual([1, 2, 3, 4, 5, 6])

    const lending = new RangeTransport()
    const relay = createChannel(lending)
    relay.pipeline.addLast<InboundHandler>('relay', {
      /**
       * Echoes each byte back separately
       * @param context used to reply
       * @param message bytes that came in
       */
      channelRead: (context: HandlerContext, message: unknown): void => {
        if (!(message instanceof ByteBuf)) return

        while (message.isReadable()) {
          context.channel.writeAndFlushEncodedSync(
            ByteBuf.wrap(Uint8Array.of(message.readUint8())),
          )
        }
      },
    })
    await relay.activate()
    void relay.handleData(Uint8Array.of(1, 2, 3, 4))

    expect<number[]>(lending.ranges).toEqual([4])
    expect<number[]>(lending.written()).toEqual([1, 2, 3, 4])
  })

  test('finishes partial writes after a drain', async (): Promise<void> => {
    const transport = new FakeTransport(2)
    const channel = createChannel(transport)
    const recorder = new Recorder('a')
    channel.pipeline.addLast<Recorder>('a', recorder)
    let settled = false

    channel.writeSync(Uint8Array.of(1, 2, 3))
    const write = channel.write(Uint8Array.of(4, 5)).then((): void => {
      settled = true
    })
    void channel.flush()
    await Bun.sleep(0)
    const early = { settled, written: transport.written() }
    transport.budget = 10
    channel.handleDrain()
    await write

    expect<boolean>(early.settled).toBe(false)
    expect<number[]>(early.written).toEqual([1, 2])
    expect<number[]>(transport.written()).toEqual([1, 2, 3, 4, 5])
    expect<string[]>(recorder.events).toEqual([
      'a:added',
      'a:unwritable',
      'a:writable',
    ])
  })

  test('joins frames written by reference and keeps their order', async (): Promise<void> => {
    const transport = new RangeTransport()
    const channel = createChannel(transport)
    const source = ByteBuf.fromString('abcdefgh')

    channel.writeEncodedSync(source.slice(0, 3))
    channel.writeEncodedSync(source.slice(3, 2))
    channel.flushEncoded()
    const joined = [...transport.ranges]

    transport.budget = 2
    channel.writeEncodedSync(source.slice(5, 3))
    channel.writeSync(Uint8Array.of(33))
    channel.writeEncodedSync(source.slice(0, 1))
    void channel.flush()
    const early = transport.text()
    transport.budget = 10
    channel.handleDrain()
    await Bun.sleep(0)

    expect<number[]>(joined).toEqual([5])
    expect<string>(early).toBe('abcdefg')
    expect<string>(transport.text()).toBe('abcdefgh!a')
    expect<number>(channel.pendingBytes).toBe(0)
  })

  test('refuses writes past the pending byte cap', async (): Promise<void> => {
    const channel = createChannel(new FakeTransport(0))

    void channel.writeAndFlush(new Uint8Array(60))
    const error = await caught(channel.writeAndFlush(new Uint8Array(8)))

    expect<boolean>(error instanceof QueueFullError).toBe(true)
    expect<string>(error.message).toBe('Write queue is full')
    expect<number>(channel.pendingBytes).toBe(60)
  })

  test('fails pending writes on close', async (): Promise<void> => {
    const transport = new FakeTransport(0)
    const channel = createChannel(transport)
    const recorder = new Recorder('a')
    channel.pipeline.addLast<Recorder>('a', recorder)
    await channel.activate()

    const write = channel.writeAndFlush(Uint8Array.of(1))
    await channel.close()
    await channel.handleClose()
    await channel.closed

    expect<string>((await caught(write)).message).toBe('Channel is closed')
    expect<string>(
      (await caught(channel.write(Uint8Array.of(2)))).message,
    ).toBe('Channel is closed')
    expect<boolean>(transport.ended).toBe(true)
    expect<string[]>(recorder.events).toEqual([
      'a:added',
      'a:active',
      'a:inactive',
    ])
  })

  test('sends unflushed writes and staged bytes before it closes', async (): Promise<void> => {
    const transport = new FakeTransport()
    const channel = createChannel(transport)
    await channel.activate()

    channel.writeSync(Uint8Array.of(1, 2))
    const offset = channel.reserve(1)
    channel.stagingBuffer[offset] = 3
    channel.commitStaged()
    await channel.close()

    expect<number[]>(transport.written()).toEqual([1, 2, 3])
    expect<boolean>(transport.ended).toBe(true)
  })

  test('holds writes to other channels made during a read for one write at the end of the turn', async (): Promise<void> => {
    const transport = new FakeTransport()
    const target = createChannel(transport)
    const source = createChannel(new FakeTransport())
    source.pipeline.addLast<InboundHandler>('fan', {
      /**
       * Passes three bytes to the other channel, flushing each
       */
      channelRead: (): void => {
        for (const byte of [1, 2, 3])
          target.writeAndFlushSync(Uint8Array.of(byte))
      },
    })
    await target.activate()
    await source.activate()

    await source.handleData(Uint8Array.of(9))
    expect<number>(transport.writes).toBe(0)

    await new Promise<void>((done: () => void): void => {
      setImmediate(done)
    })
    expect<number[]>(transport.written()).toEqual([1, 2, 3])
    expect<number>(transport.writes).toBe(1)
  })

  test('waits out the flush delay and sends what built up in one write', async (): Promise<void> => {
    const transport = new FakeTransport()
    const channel = new Channel(transport, {
      /**
       * Keeps logs out of the test output
       */
      logger: new MemoryLogger(),
      /**
       * Long enough to span a few turns
       */
      flushDelay: 20,
    })
    channel.pipeline.addLast<InboundHandler>('echo', {
      /**
       * Sends the byte straight back
       * @param context the connection
       * @param message what arrived
       */
      channelRead: (context: HandlerContext, message: unknown): void => {
        if (message instanceof ByteBuf) {
          context.channel.writeAndFlushSync(Uint8Array.of(message.readUint8()))
        }
      },
    })
    await channel.activate()

    await channel.handleData(Uint8Array.of(1))
    await new Promise<void>((done: () => void): void => {
      setImmediate(done)
    })
    await channel.handleData(Uint8Array.of(2))
    expect<number>(transport.writes).toBe(0)

    await Bun.sleep(30)
    expect<number[]>(transport.written()).toEqual([1, 2])
    expect<number>(transport.writes).toBe(1)

    channel.writeAndFlushSync(Uint8Array.of(3))
    await channel.close()
    expect<number[]>(transport.written()).toEqual([1, 2, 3])
  })

  test('closes from a handler or the peer', async (): Promise<void> => {
    const transport = new FakeTransport()
    const byPeer = createChannel(transport)
    const byHandler = createChannel(new FakeTransport())
    const events: string[] = []
    byPeer.pipeline.addLast<Recorder>('peer', new Recorder('peer', events))
    byHandler.pipeline.addLast<Recorder>('own', new Recorder('own', events))
    byHandler.pipeline.addFirst<InboundHandler>('closer', {
      /**
       * Closes instead of passing the read on
       * @param context used to close
       */
      channelRead: (context: HandlerContext): Promise<void> => context.close(),
    })
    await Promise.all([byPeer.activate(), byHandler.activate()])

    await byPeer.handleClose()
    await byPeer.handleData(Uint8Array.of(1))
    await byHandler.handleData(Uint8Array.of(1))
    await Promise.all([byPeer.closed, byHandler.closed])

    expect<boolean>(transport.ended).toBe(false)
    expect<string[]>(
      events.filter((event: string): boolean => event.endsWith('inactive')),
    ).toEqual(['peer:inactive', 'own:inactive'])
    expect<string[]>(
      events.filter((event: string): boolean => event.endsWith('read')),
    ).toEqual([])
  })

  test('runs async reads one at a time after setup', async (): Promise<void> => {
    const transport = new FakeTransport()
    const channel = createChannel(transport)
    const seen: number[] = []
    let running = 0
    let most = 0

    const activation = channel.activate(async (): Promise<void> => {
      await Bun.sleep(5)
      channel.pipeline.addLast<InboundHandler>('slow', {
        /**
         * Sleeps longer on even bytes to shake up the order
         * @param context not used
         * @param message one byte buffer
         */
        channelRead: async (
          context: HandlerContext,
          message: ByteBuf,
        ): Promise<void> => {
          running += 1
          most = Math.max(most, running)
          await Bun.sleep(message.getUint8(0) % 2 === 0 ? 5 : 1)
          seen.push(message.getUint8(0))
          running -= 1
        },
      })
    })
    const reads = [1, 2, 3, 4].map((value: number): Promise<void> =>
      channel.handleData(Uint8Array.of(value)),
    )
    const paused = transport.paused
    await Promise.all([activation, ...reads])

    expect<number[]>(seen).toEqual([1, 2, 3, 4])
    expect<number>(most).toBe(1)
    expect<boolean>(paused).toBe(true)
    expect<boolean>(transport.paused).toBe(false)
    expect<number>(transport.pauses).toBe(1)
  })

  test('flushes a write held up by an async handler', async (): Promise<void> => {
    const transport = new FakeTransport()
    const channel = createChannel(transport)
    channel.pipeline.addLast<OutboundHandler>('lookup', {
      /**
       * Waits a bit then passes the write on
       * @param context where to write next
       * @param message outgoing bytes
       */
      write: async (
        context: HandlerContext,
        message: unknown,
      ): Promise<void> => {
        await Bun.sleep(5)
        await context.write(message)
      },
    })

    await channel.writeAndFlush(Uint8Array.of(7))

    expect<number[]>(transport.written()).toEqual([7])
  })
})
