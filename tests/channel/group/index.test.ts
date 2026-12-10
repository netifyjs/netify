import { describe, expect, test } from 'bun:test'

import { ByteBuf, ByteBufPool } from '../../../src/buffer/index.ts'
import {
  Channel,
  ChannelGroup,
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
): Channel => {
  const channel = new Channel(transport, {
    /**
     * No log noise in the output
     */
    logger: new MemoryLogger(),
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
})
