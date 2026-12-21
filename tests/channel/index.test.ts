import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../src/buffer/index.ts'
import {
  Channel,
  FlushScheduler,
  QueueFullError,
  type Flushable,
  type HandlerContext,
  type InboundHandler,
  type Outbound,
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
  test('holds writes for a flush and sends what is queued before it closes', async (): Promise<void> => {
    const transport = new FakeTransport()
    const channel = createChannel(transport)
    channel.activate()

    channel.write(ByteBuf.wrap(Uint8Array.of(1, 2)))
    channel.write(Uint8Array.of(3))
    const held = transport.written()
    channel.flush()
    const same = transport.written()
    await channel.flushed()
    const flushed = transport.written()

    const offset = channel.reserve(2)
    channel.stagingBuffer.set([4, 5], offset)
    channel.commit()
    channel.write(Uint8Array.of(6))
    await channel.close()
    channel.writeAndFlush(Uint8Array.of(7))

    expect<number[][]>([held, same, flushed]).toEqual([[], [], [1, 2, 3]])
    expect<number[]>(transport.written()).toEqual([1, 2, 3, 4, 5, 6])
    expect<boolean>(transport.ended).toBe(true)
    expect<number>(channel.pendingBytes).toBe(0)
    expect<string>((await caught(channel.flushed())).message).toBe(
      'Channel is closed',
    )
    expect<string>((await caught(channel.writable())).message).toBe(
      'Channel is closed',
    )
  })

  test('sends a turn of flushes in one write and a read at its end', async (): Promise<void> => {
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
          context.writeAndFlush(Uint8Array.of(message.readUint8()))
        }
      },
    })
    channel.activate()

    for (const byte of [1, 2, 3]) channel.writeAndFlush(Uint8Array.of(byte))
    const held = [...transport.ranges]
    await Bun.sleep(0)
    const turn = [...transport.ranges]
    channel.receiveBytes(Uint8Array.of(4, 5))

    expect<number[]>(held).toEqual([])
    expect<number[]>(turn).toEqual([3])
    expect<number[]>(transport.ranges).toEqual([3, 2])
    expect<number[]>(transport.written()).toEqual([1, 2, 3, 4, 5])

    const lending = new RangeTransport()
    const relay = createChannel(lending)
    relay.pipeline.addLast<InboundHandler>('relay', {
      /**
       * Sends each byte back as an encoded frame
       * @param context used to reply
       * @param message bytes that came in
       */
      channelRead: (context: HandlerContext, message: unknown): void => {
        if (!(message instanceof ByteBuf)) return

        while (message.isReadable()) {
          context.channel.send(ByteBuf.wrap(Uint8Array.of(message.readUint8())))
        }
      },
    })
    relay.activate()
    relay.receiveBytes(Uint8Array.of(1, 2, 3, 4))

    expect<number[]>(lending.ranges).toEqual([4])
    expect<number[]>(lending.written()).toEqual([1, 2, 3, 4])
  })

  test('finishes partial writes after a drain and reports writability', async (): Promise<void> => {
    const transport = new FakeTransport(2)
    const channel = createChannel(transport)
    const recorder = new Recorder('a')
    channel.pipeline.addLast<Recorder>('a', recorder)
    let settled = false

    channel.write(Uint8Array.of(1, 2, 3))
    channel.writeAndFlush(Uint8Array.of(4, 5))
    const flushed = channel.flushed().then((): void => {
      settled = true
    })
    await Bun.sleep(0)
    const early = { settled, written: transport.written() }
    const writable = channel.writable()
    transport.budget = 10
    channel.drained()
    await Promise.all([flushed, writable])
    await Bun.sleep(0)

    expect<boolean>(early.settled).toBe(false)
    expect<number[]>(early.written).toEqual([1, 2])
    expect<number[]>(transport.written()).toEqual([1, 2, 3, 4, 5])
    expect<string[]>(recorder.events).toEqual([
      'a:added',
      'a:unwritable',
      'a:writable',
    ])
  })

  test('pauses reads while writes are backed up if asked to', async (): Promise<void> => {
    const transport = new FakeTransport(0)
    const channel = new Channel(transport, {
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
       * Stops reading while unwritable
       */
      pauseWhenUnwritable: true,
    })
    const recorder = new Recorder('a')
    channel.pipeline.addLast<Recorder>('a', recorder)
    channel.activate()

    channel.writeAndFlush(Uint8Array.of(1, 2, 3, 4, 5))
    await Bun.sleep(0)
    channel.receiveBytes(Uint8Array.of(9))
    const paused = [channel.isReadPaused, transport.paused]
    const early = recorder.messages.length
    transport.budget = Number.POSITIVE_INFINITY
    channel.drained()
    await Bun.sleep(0)

    expect<boolean[]>(paused).toEqual([true, true])
    expect<number>(early).toBe(0)
    expect<boolean>(channel.isReadPaused).toBe(false)
    expect<number>(recorder.messages.length).toBe(1)
  })

  test('queues large writes by reference and keeps their order', async (): Promise<void> => {
    const transport = new RangeTransport(100)
    const large = new Uint8Array(5000).fill(97)
    const expected = [33, ...large, 34]
    const channel = new Channel(transport, {
      /**
       * Keeps logs out of the test output
       */
      logger: new MemoryLogger(),
    })

    channel.write(Uint8Array.of(33))
    channel.write(large)
    channel.writeAndFlush(Uint8Array.of(34))
    await Bun.sleep(0)
    const early = transport.written().length
    transport.budget = Number.POSITIVE_INFINITY
    channel.drained()
    await channel.flushed()

    expect<number>(early).toBe(100)
    expect<number[]>(transport.ranges).toEqual([100, 4902])
    expect<number[]>(transport.written()).toEqual(expected)
    expect<number>(channel.pendingBytes).toBe(0)
  })

  test('fails the channel past the pending byte cap', async (): Promise<void> => {
    const transport = new FakeTransport(0)
    const channel = createChannel(transport)
    const recorder = new Recorder('a')
    channel.pipeline.addLast<Recorder>('a', recorder)
    channel.activate()

    channel.writeAndFlush(new Uint8Array(60))
    channel.writeAndFlush(new Uint8Array(8))
    await channel.closed

    const [error] = recorder.errors
    expect<boolean>(error instanceof QueueFullError).toBe(true)
    expect<string>(error instanceof Error ? error.message : '').toBe(
      'Write queue is full',
    )
    expect<boolean>(transport.ended).toBe(true)
    expect<string[]>(recorder.events).toEqual([
      'a:added',
      'a:active',
      'a:unwritable',
      'a:error',
      'a:inactive',
    ])
  })

  test('closes from a handler, the peer or a timeout', async (): Promise<void> => {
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
    byPeer.activate()
    byHandler.activate()

    byPeer.ended()
    byPeer.receiveBytes(Uint8Array.of(1))
    byHandler.receiveBytes(Uint8Array.of(1))
    await Promise.all([byPeer.closed, byHandler.closed])

    expect<boolean>(transport.ended).toBe(false)
    expect<string[]>(events).toEqual([
      'peer:added',
      'own:added',
      'peer:active',
      'own:active',
      'peer:inactive',
      'own:inactive',
    ])

    const stuck = new FakeTransport(0)
    const stubborn = new Channel(stuck, {
      /**
       * Keeps logs out of the test output
       */
      logger: new MemoryLogger(),
      /**
       * Gives up quickly
       */
      closeTimeout: 20,
    })
    stubborn.activate()
    stubborn.writeAndFlush(Uint8Array.of(1))
    const start = performance.now()
    await stubborn.close()

    expect<number>(performance.now() - start).toBeGreaterThanOrEqual(15)
    expect<boolean>(stuck.ended).toBe(true)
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
        for (const byte of [1, 2, 3]) {
          target.writeAndFlush(Uint8Array.of(byte))
        }
      },
    })
    target.activate()
    source.activate()

    source.receiveBytes(Uint8Array.of(9))
    await Promise.resolve()
    const during = transport.writes
    await new Promise<void>((done: () => void): void => {
      setImmediate(done)
    })

    expect<number>(during).toBe(0)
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
          context.writeAndFlush(Uint8Array.of(message.readUint8()))
        }
      },
    })
    channel.activate()

    channel.receiveBytes(Uint8Array.of(1))
    await new Promise<void>((done: () => void): void => {
      setImmediate(done)
    })
    channel.receiveBytes(Uint8Array.of(2))
    const early = transport.writes
    await Bun.sleep(30)
    const late = { written: transport.written(), writes: transport.writes }
    channel.writeAndFlush(Uint8Array.of(3))
    await channel.close()

    expect<number>(early).toBe(0)
    expect<number[]>(late.written).toEqual([1, 2])
    expect<number>(late.writes).toBe(1)
    expect<number[]>(transport.written()).toEqual([1, 2, 3])
  })

  test('holds reads back while paused and hands them over in order', async (): Promise<void> => {
    const transport = new FakeTransport()
    const channel = createChannel(transport)
    const seen: number[] = []
    const done = Promise.withResolvers<undefined>()
    let running = 0
    let most = 0
    channel.pipeline.addLast<InboundHandler>('slow', {
      /**
       * Holds reads back while it sleeps, longer on even bytes
       * @param context the connection
       * @param message one byte
       */
      channelRead: async (
        context: HandlerContext,
        message: unknown,
      ): Promise<void> => {
        if (!(message instanceof ByteBuf)) return

        const value = message.getUint8(0)
        context.channel.pauseReads()
        running += 1
        most = Math.max(most, running)
        await Bun.sleep(value % 2 === 0 ? 5 : 1)
        seen.push(value)
        running -= 1
        context.channel.resumeReads()
        if (seen.length === 4) done.resolve(undefined)
      },
    })
    channel.activate()

    for (const value of [1, 2, 3, 4]) channel.receiveBytes(Uint8Array.of(value))
    const paused = transport.paused
    await done.promise

    expect<number[]>(seen).toEqual([1, 2, 3, 4])
    expect<number>(most).toBe(1)
    expect<boolean[]>([paused, transport.paused]).toEqual([true, false])

    const flooded = createChannel(new FakeTransport())
    const recorder = new Recorder('a')
    flooded.pipeline.addLast<Recorder>('a', recorder)
    flooded.activate()
    flooded.pauseReads()
    flooded.receiveBytes(new Uint8Array(Channel.defaultMaxBacklogBytes + 1))
    await flooded.closed

    expect<unknown[]>(recorder.errors).toEqual([
      new Error('Read backlog is full'),
    ])

    const deep = createChannel(new FakeTransport())
    let count = 0
    deep.pipeline.addLast<InboundHandler>('counter', {
      /**
       * Counts delivered reads
       */
      channelRead: (): void => {
        count += 1
      },
    })
    deep.activate()
    deep.pauseReads()
    for (let index = 0; index < 5000; index++) {
      deep.receiveBytes(Uint8Array.of(1))
    }

    deep.resumeReads()
    expect<number>(count).toBe(5000)
  })

  test('lets go of handled reads while more keep arriving', async (): Promise<void> => {
    const channel = createChannel(new FakeTransport())
    const handled: WeakRef<object>[] = []
    channel.pipeline.addLast<InboundHandler>('slow', {
      /**
       * Pauses on every message
       * @param context the connection
       * @param message what arrived
       */
      channelRead: (context: HandlerContext, message: unknown): void => {
        context.channel.pauseReads()
        handled.push(new WeakRef<object>(message as object))
      },
    })
    channel.activate()

    channel.receive({ index: 0 }, 1)
    for (let index = 1; index <= 1000; index++) {
      channel.receive({ index }, 1)
      if (index > 1) channel.resumeReads()
    }

    await Bun.sleep(0)
    Bun.gc(true)
    const alive = handled.filter(
      (reference: WeakRef<object>): boolean => reference.deref() !== undefined,
    )

    expect<number>(handled.length).toBe(1000)
    expect<number>(alive.length).toBeLessThan(50)
    expect<boolean>(channel.isOpen).toBe(true)
  })

  test('closes a channel whose setup throws', async (): Promise<void> => {
    const channel = createChannel(new FakeTransport())
    const recorder = new Recorder('a')
    channel.pipeline.addLast<Recorder>('a', recorder)

    channel.activate((): void => {
      throw new Error('Setup failed')
    })
    await channel.closed

    expect<boolean>(channel.isActive).toBe(false)
    expect<unknown[]>(recorder.errors).toEqual([new Error('Setup failed')])
  })

  test('copies borrowed ranges without direct support and cancels delayed flushes cleanly', async (): Promise<void> => {
    const queued: Uint8Array[] = []
    const transport = new FakeTransport()
    const channel = new Channel(transport, {
      /**
       * Keeps logs out of the test output
       */
      logger: new MemoryLogger(),
      /**
       * Custom outbound lacking writeBorrowedRange
       * @param inner unused transport
       */
      outbound: (): Outbound => ({
        isWritable: true,
        pendingBytes: 0,
        writtenBytes: 0,
        stagingBuffer: new Uint8Array(0),
        write: (message: unknown): void => {
          if (message instanceof Uint8Array) queued.push(message)
        },
        reserve: (): number => -1,
        commit: (): void => undefined,
        flush: (): void => undefined,
        send: (): void => undefined,
        drain: (): void => undefined,
        flushed: (): Promise<void> => Promise.resolve(),
        reading: (): void => undefined,
        fail: (): void => undefined,
      }),
    })
    const source = Uint8Array.of(10, 20, 30, 40)
    channel.queueBorrowedRange(source, 1, 2)
    source.fill(0)

    expect<number[]>([...(queued[0] ?? [])]).toEqual([20, 30])

    let fired = 0
    const target: Flushable = {
      /**
       * Counts delayed flushes
       */
      send: (): void => {
        fired += 1
      },
    }
    const scheduler = new FlushScheduler()
    scheduler.cancel(target)
    scheduler.later(target, 15)
    scheduler.cancel(target)
    await Bun.sleep(30)

    expect<number>(fired).toBe(0)
  })

  test('defers native transport pause until bytes arrive while logically paused', (): void => {
    let pauseCalls = 0
    let resumeCalls = 0
    const transport = new FakeTransport()
    const basePause = transport.pause.bind(transport)
    const baseResume = transport.resume.bind(transport)
    transport.pause = (): boolean => {
      pauseCalls += 1
      return basePause()
    }
    transport.resume = (): void => {
      resumeCalls += 1
      baseResume()
    }

    const channel = createChannel(transport)
    const recorder = new Recorder('a')
    channel.pipeline.addLast<Recorder>('a', recorder)
    channel.activate()

    channel.pauseReads()
    expect<boolean>(channel.isReadPaused).toBe(true)
    expect<boolean>(transport.paused).toBe(false)
    expect<number[]>([pauseCalls, resumeCalls]).toEqual([0, 0])

    channel.resumeReads()
    expect<boolean>(channel.isReadPaused).toBe(false)
    expect<number[]>([pauseCalls, resumeCalls]).toEqual([0, 0])

    channel.pauseReads()
    channel.receiveBytes(Uint8Array.of(7))
    expect<boolean>(transport.paused).toBe(true)
    expect<number[]>([pauseCalls, resumeCalls]).toEqual([1, 0])
    expect<number>(recorder.messages.length).toBe(0)

    channel.resumeReads()
    expect<boolean>(transport.paused).toBe(false)
    expect<number[]>([pauseCalls, resumeCalls]).toEqual([1, 1])
    expect<number>(recorder.messages.length).toBe(1)
  })
})
