import { describe, expect, test } from 'bun:test'

import { ByteBuf, ByteBufPool } from '../../../src/buffer/index.ts'
import {
  Channel,
  ChannelGroup,
  SlowConsumerGuard,
  type HandlerContext,
  type OutboundHandler,
} from '../../../src/channel/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'
import { FakeTransport } from '../../fixtures/transport/index.ts'

/**
 * Active channel on a fake socket
 * @param transport pass one in to look at writes
 */
const createChannel = (
  transport: FakeTransport = new FakeTransport(),
  highWaterMark?: number,
  lowWaterMark?: number,
): Channel => {
  const channel = new Channel(transport, {
    /**
     * No log noise in the output
     */
    logger: new MemoryLogger(),
    ...(highWaterMark !== undefined
      ? {
          /**
           * Low ceiling so tests can back it up easily
           */
          highWaterMark,
          /**
           * Short drain wait on stalled test sockets
           */
          closeTimeout: 10,
        }
      : {}),
    ...(lowWaterMark !== undefined
      ? {
          /**
           * Floor below the high water mark
           */
          lowWaterMark,
        }
      : {}),
  })

  channel.activate()
  return channel
}

/**
 * Ids of the channels, in order
 * @param channels usually a group
 */
const idsOf = (channels: Iterable<Channel>): number[] =>
  [...channels].map((channel: Channel): number => channel.id)

describe('ChannelGroup', (): void => {
  test('writes through matching pipelines and drops members that close', async (): Promise<void> => {
    const senderTransport = new FakeTransport()
    const otherTransport = new FakeTransport()
    const sender = createChannel(senderTransport)
    const other = createChannel(otherTransport)
    const leaving = createChannel()

    other.pipeline.addLast<OutboundHandler>('copier', {
      /**
       * Writes a copy, which moves the reader index of what it got
       * @param context where to write next
       * @param message buffer to copy
       */
      write: (context: HandlerContext, message: ByteBuf): void => {
        context.write(ByteBuf.allocate().writeBytes(message))
      },
    })
    const group = new ChannelGroup()
      .add(sender)
      .add(other)
      .add(leaving)
      .add(sender)
    const message = ByteBuf.fromString('hi')

    group.writeAndFlush(message, ChannelGroup.except(sender))
    await leaving.close()
    await other.flushed()

    expect<string>(senderTransport.text()).toBe('')
    expect<string>(otherTransport.text()).toBe('hi')
    expect<number>(message.readableBytes).toBe(2)
    expect<number[]>(idsOf(group)).toEqual([sender.id, other.id])
    expect<boolean>(group.has(leaving)).toBe(false)
  })

  test('broadcasts around the pipeline and closes matching members', async (): Promise<void> => {
    const transports = [new FakeTransport(), new FakeTransport()]
    const group = new ChannelGroup()
    for (const transport of transports) {
      const channel = createChannel(transport)
      channel.pipeline.addLast<OutboundHandler>('encoder', {
        /**
         * Should never be reached by a broadcast
         */
        write: (): void => {
          throw new Error('Pipeline ran')
        },
      })
      group.add(channel)
    }

    const sent = group.broadcast(ByteBuf.fromString('tick'))
    group.broadcast(Uint8Array.of(33))
    await Bun.sleep(0)
    const [first] = group
    await group.close((channel: Channel): boolean => channel === first)

    expect<number>(sent).toBe(2)
    expect<string[]>(
      transports.map((transport: FakeTransport): string => transport.text()),
    ).toEqual(['tick!', 'tick!'])
    expect<boolean[]>(
      transports.map((transport: FakeTransport): boolean => transport.ended),
    ).toEqual([true, false])
    expect<number>(group.size).toBe(1)
  })

  test('broadcasts to active channels matching a predicate without mutating buffers', async (): Promise<void> => {
    const matchedTransport = new FakeTransport()
    const skippedTransport = new FakeTransport()
    const closedTransport = new FakeTransport()
    const inactiveTransport = new FakeTransport()
    const matched = createChannel(matchedTransport)
    const skipped = createChannel(skippedTransport)
    const closed = createChannel(closedTransport)
    const inactive = new Channel(inactiveTransport, {
      /**
       * No log noise in the output
       */
      logger: new MemoryLogger(),
    })
    const group = new ChannelGroup()
      .add(matched)
      .add(skipped)
      .add(closed)
      .add(inactive)

    void closed.close()
    const buffer = ByteBuf.fromString('ping')
    const raw = Uint8Array.of(33)
    const visited: number[] = []

    const bufferCount = group.broadcastWhere(
      buffer,
      (channel: Channel): boolean => {
        visited.push(channel.id)
        return channel === matched
      },
    )
    const rawCount = group.broadcastWhere(
      raw,
      (channel: Channel): boolean => channel === matched,
    )
    await matched.flushed()

    expect<number>(bufferCount).toBe(1)
    expect<number>(rawCount).toBe(1)
    expect<number[]>(visited).toEqual([matched.id, skipped.id])
    expect<string>(matchedTransport.text()).toBe('ping!')
    expect<string>(skippedTransport.text()).toBe('')
    expect<string>(closedTransport.text()).toBe('')
    expect<string>(inactiveTransport.text()).toBe('')
    expect<number>(buffer.readerIndex).toBe(0)
    expect<number>(buffer.readableBytes).toBe(4)
    expect<Uint8Array>(raw).toEqual(Uint8Array.of(33))
  })

  test('copies pooled buffers that share backing memory before broadcasting', async (): Promise<void> => {
    const firstTransport = new FakeTransport(0)
    const secondTransport = new FakeTransport(0)
    const first = createChannel(firstTransport)
    const second = createChannel(secondTransport)
    const group = new ChannelGroup().add(first).add(second)
    const pool = new ByteBufPool(4)

    const backing = ByteBuf.wrap(Uint8Array.of(1, 2, 3, 4))
    const pooledAll = backing.sliceInto(0, 4, ByteBuf.forPool(pool))
    group.broadcast(pooledAll)
    backing.setUint8(0, 99)
    pooledAll.release()

    const pooledExcept = backing.sliceInto(1, 2, ByteBuf.forPool(pool))
    group.broadcastExcept(pooledExcept, first)
    backing.setUint8(1, 88)
    pooledExcept.release()

    const pooledWhere = backing.sliceInto(2, 2, ByteBuf.forPool(pool))
    group.broadcastWhere(
      pooledWhere,
      (channel: Channel): boolean => channel === first,
    )
    backing.setUint8(2, 77)
    pooledWhere.release()

    firstTransport.budget = Number.POSITIVE_INFINITY
    secondTransport.budget = Number.POSITIVE_INFINITY
    first.drained()
    second.drained()
    await Promise.all([first.flushed(), second.flushed()])

    expect<number[]>(firstTransport.written()).toEqual([1, 2, 3, 4, 3, 4])
    expect<number[]>(secondTransport.written()).toEqual([1, 2, 3, 4, 2, 3])
  })

  test('drops frames for unwritable members, resets after draining and closes at maxDrops', async (): Promise<void> => {
    const fastTransport = new FakeTransport()
    const slowTransport = new FakeTransport(0)
    const fast = createChannel(fastTransport)
    const slow = createChannel(slowTransport, 4, 2)
    const events: string[] = []
    const group = new ChannelGroup({
      /**
       * Drop frames while backed up and close after three in a row
       */
      slowConsumer: {
        /**
         * Skip unwritable channels
         */
        policy: 'drop',
        /**
         * Close on the third consecutive drop
         */
        maxDrops: 3,
        /**
         * Record every slow action
         */
        onSlow: (
          channel: Channel,
          action: 'drop' | 'close',
          drops: number,
        ): void => {
          events.push(`${String(channel.id)}:${action}:${String(drops)}`)
        },
      },
    })
      .add(fast)
      .add(slow)

    slow.send(new TextEncoder().encode('full!'))
    await Bun.sleep(0)
    expect<boolean>(slow.isWritable).toBe(false)

    expect<number>(group.broadcast(ByteBuf.fromString('a'))).toBe(1)
    expect<number>(group.broadcastExcept(ByteBuf.fromString('b'), fast)).toBe(0)
    expect<number>(group.dropped).toBe(2)

    slowTransport.budget = Number.POSITIVE_INFINITY
    slow.drained()
    await slow.flushed()
    expect<boolean>(slow.isWritable).toBe(true)

    expect<number>(group.broadcast(ByteBuf.fromString('c'))).toBe(2)
    await slow.flushed()

    slowTransport.budget = 0
    slow.send(new TextEncoder().encode('back!'))
    await Bun.sleep(0)
    expect<boolean>(slow.isWritable).toBe(false)

    group.writeAndFlush(ByteBuf.fromString('d'))
    expect<number>(
      group.broadcastWhere(ByteBuf.fromString('e'), (): boolean => true),
    ).toBe(1)
    expect<number>(group.broadcast(ByteBuf.fromString('f'))).toBe(1)
    await slow.closed
    await fast.flushed()

    expect<string>(fastTransport.text()).toBe('acdef')
    expect<number>(group.dropped).toBe(5)
    expect<number>(group.closedSlow).toBe(1)
    expect<boolean>(group.has(slow)).toBe(false)
    expect<boolean>(slowTransport.ended).toBe(true)
    expect<string[]>(events).toEqual([
      `${String(slow.id)}:drop:1`,
      `${String(slow.id)}:drop:2`,
      `${String(slow.id)}:drop:1`,
      `${String(slow.id)}:drop:2`,
      `${String(slow.id)}:close:3`,
    ])
  })

  test('closes unwritable members immediately under the close policy and checks options', async (): Promise<void> => {
    const fastTransport = new FakeTransport()
    const slowTransport = new FakeTransport(0)
    const fast = createChannel(fastTransport)
    const slow = createChannel(slowTransport, 4, 2)
    const events: string[] = []
    const group = new ChannelGroup({
      /**
       * Close backed-up channels on the first blocked send
       */
      slowConsumer: {
        /**
         * Disconnect unwritable members right away
         */
        policy: 'close',
        /**
         * Record the close and throw to verify isolation
         */
        onSlow: (
          channel: Channel,
          action: 'drop' | 'close',
          drops: number,
        ): void => {
          events.push(`${String(channel.id)}:${action}:${String(drops)}`)
          throw new Error('Hook failed')
        },
      },
    })
      .add(fast)
      .add(slow)

    slow.send(new TextEncoder().encode('full!'))
    expect<boolean>(slow.isWritable).toBe(false)

    expect<number>(group.broadcast(ByteBuf.fromString('hi'))).toBe(1)
    await slow.closed
    await fast.flushed()

    expect<string>(fastTransport.text()).toBe('hi')
    expect<number>(group.dropped).toBe(0)
    expect<number>(group.closedSlow).toBe(1)
    expect<boolean>(group.has(slow)).toBe(false)
    expect<boolean>(slowTransport.ended).toBe(true)
    expect<string[]>(events).toEqual([`${String(slow.id)}:close:1`])

    expect<() => ChannelGroup>(
      (): ChannelGroup =>
        new ChannelGroup({
          /**
           * Reject negative drop limits
           */
          slowConsumer: {
            /**
             * Drop policy with bad cap
             */
            policy: 'drop',
            /**
             * Negative cap
             */
            maxDrops: -1,
          },
        }),
    ).toThrow('Drop limit is invalid')
  })

  test('skips closed adds, allows pre-active adds, deduplicates close hooks and clears streaks on drain', async (): Promise<void> => {
    const preActive = new Channel(new FakeTransport(), {
      /**
       * Suppresses test console logs
       */
      logger: new MemoryLogger(),
    })
    const closed = createChannel()
    await closed.close()

    const active = createChannel()
    let closedThenCalls = 0
    const originalThen = active.closed.then.bind(active.closed)
    Reflect.defineProperty(active.closed, 'then', {
      /**
       * Counts attached close listeners
       */
      value: (
        onFulfilled?: (() => void) | null,
        onRejected?: ((reason: unknown) => void) | null,
      ): Promise<void> => {
        closedThenCalls += 1
        return originalThen(onFulfilled, onRejected)
      },
    })

    const group = new ChannelGroup()
    group.add(closed)
    expect<number>(group.size).toBe(0)
    expect<boolean>(group.has(closed)).toBe(false)

    group.add(preActive)
    expect<boolean>(group.has(preActive)).toBe(true)
    group.remove(preActive)

    group.add(active)
    group.remove(active)
    group.add(active)
    group.remove(active)
    group.add(active)
    expect<number>(closedThenCalls).toBe(1)

    await active.close()
    await active.closed
    expect<boolean>(group.has(active)).toBe(false)
    group.add(active)
    expect<boolean>(group.has(active)).toBe(false)

    const events: string[] = []
    const slowTransport = new FakeTransport(0)
    const healthyTransport = new FakeTransport()
    const slowChannel = createChannel(slowTransport, 4, 2)
    const healthyChannel = createChannel(healthyTransport)
    const guard = SlowConsumerGuard.from({
      /**
       * Drop frames while backed up
       */
      policy: 'drop',
      /**
       * Close after three consecutive drops
       */
      maxDrops: 3,
      /**
       * Capture slow events
       */
      onSlow: (
        channel: Channel,
        action: 'drop' | 'close',
        drops: number,
      ): void => {
        events.push(`${String(channel.id)}:${action}:${String(drops)}`)
      },
    })
    if (guard === null) throw new Error('Expected slow consumer guard')

    const detached: number[] = []
    const detach = (channel: Channel): void => {
      detached.push(channel.id)
    }

    slowChannel.send(new TextEncoder().encode('full!'))
    expect<boolean>(slowChannel.isWritable).toBe(false)
    expect<boolean>(guard.check(slowChannel, detach)).toBe(false)
    expect<boolean>(guard.isTracked(slowChannel)).toBe(true)
    expect<boolean>(guard.isTracked(healthyChannel)).toBe(false)

    slowTransport.budget = Number.POSITIVE_INFINITY
    slowChannel.drained()
    await slowChannel.flushed()
    await Bun.sleep(0)

    expect<boolean>(guard.isTracked(slowChannel)).toBe(false)
    expect<boolean>(guard.hasTracked).toBe(false)

    const closedTransport = new FakeTransport(0)
    const closedChannel = createChannel(closedTransport, 4, 2)
    closedChannel.send(new TextEncoder().encode('full!'))
    await closedChannel.abort()

    const droppedBefore = guard.dropped
    const closedBefore = guard.closed
    expect<boolean>(guard.check(closedChannel, detach)).toBe(false)
    expect<number[]>(detached).toEqual([closedChannel.id])
    expect<number>(guard.dropped).toBe(droppedBefore)
    expect<number>(guard.closed).toBe(closedBefore)
    expect<string[]>(events).toEqual([`${String(slowChannel.id)}:drop:1`])
  })
})
