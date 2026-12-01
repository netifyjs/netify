import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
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
const createChannel = async (
  transport: FakeTransport = new FakeTransport(),
): Promise<Channel> => {
  const channel = new Channel(transport, {
    /**
     * No log noise in the output
     */
    logger: new MemoryLogger(),
  })

  await channel.activate()
  return channel
}

/**
 * Ids of the channels, in order
 * @param channels usually a group
 */
const idsOf = (channels: Iterable<Channel>): number[] =>
  [...channels].map((channel: Channel): number => channel.id)

describe('ChannelGroup', (): void => {
  test('writes to matching channels until they close', async (): Promise<void> => {
    const senderTransport = new FakeTransport()
    const otherTransport = new FakeTransport()
    const brokenTransport = new FakeTransport()
    brokenTransport.end()
    const sender = await createChannel(senderTransport)
    const other = await createChannel(otherTransport)
    const failing = await createChannel(brokenTransport)

    other.pipeline.addLast<OutboundHandler>('copier', {
      /**
       * Writes a copy, which moves the reader index on the original
       * @param context where to write next
       * @param message buffer to copy
       */
      write: (context: HandlerContext, message: ByteBuf): Promise<void> =>
        context.write(ByteBuf.allocate().writeBytes(message)),
    })
    const group = new ChannelGroup()
      .add(sender)
      .add(other)
      .add(failing)
      .add(sender)
    const message = ByteBuf.fromString('hi')

    const result = await group.writeAndFlush(
      message,
      ChannelGroup.except(sender),
    )
    await other.close()
    await Bun.sleep(0)

    expect<string>(senderTransport.text()).toBe('')
    expect<string>(otherTransport.text()).toBe('hi')
    expect<number>(message.readableBytes).toBe(2)
    expect<number[]>(idsOf(result.succeeded)).toEqual([other.id])
    expect<number[]>(
      result.failed.map((failure): number => failure.channel.id),
    ).toEqual([failing.id])
    expect<number[]>(idsOf(group)).toEqual([sender.id, failing.id])
    expect<Channel | null>(group.find(sender.id)).toBe(sender)
  })

  test('broadcasts around the pipeline', async (): Promise<void> => {
    const transports = [new FakeTransport(), new FakeTransport()]
    const group = new ChannelGroup()
    for (const transport of transports) {
      const channel = await createChannel(transport)
      channel.pipeline.addLast<OutboundHandler>('encoder', {
        /**
         * Should never be reached by a broadcast
         */
        write: (): Promise<void> => {
          throw new Error('Pipeline ran')
        },
      })
      group.add(channel)
    }

    const result = await group.broadcast(ByteBuf.fromString('tick'))
    const sent = group.broadcastSync(ByteBuf.fromString('tock'))
    await Bun.sleep(0)

    expect<number>(result.succeeded.length).toBe(2)
    expect<number>(sent).toBe(2)
    expect<string[]>(
      transports.map((transport: FakeTransport): string => transport.text()),
    ).toEqual(['ticktock', 'ticktock'])
  })
})
