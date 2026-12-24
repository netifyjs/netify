import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  test,
} from 'bun:test'

import { ByteBuf } from '../../src/buffer/index.ts'
import type {
  Channel,
  ChannelHandler,
  HandlerContext,
} from '../../src/channel/index.ts'
import {
  DatagramBootstrap,
  DatagramPacket,
  type DatagramChannel,
  type PacketAddress,
} from '../../src/udp/index.ts'
import { type LogEntry, MemoryLogger } from '../fixtures/logger/index.ts'

/**
 * Connection threads under test, or undefined for none
 */
let threads: number | undefined

/**
 * Settings that put a server on the threads under test
 */
const onThreads = (): { readonly threads?: number } =>
  threads === undefined ? {} : { threads }

const hostname = '127.0.0.1'
const channels: Channel[] = []

/**
 * Holds on to packets and errors, with an optional pause per packet
 * @class
 */
class PacketCollector {
  /**
   * Everything that's arrived
   */
  public readonly packets: DatagramPacket[]

  /**
   * Messages of errors that reached it
   */
  public readonly errors: string[]

  /**
   * Milliseconds to dawdle over each packet
   */
  private readonly delay: number

  /**
   * Nothing in yet
   * @param delay pause per packet, none by default
   */
  public constructor(delay = 0) {
    this.packets = []
    this.errors = []
    this.delay = delay
  }

  /**
   * Keeps packets, holding later reads back during a nap if asked
   * @param context gives the channel to pause
   * @param message should be a DatagramPacket
   */
  public async channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (!(message instanceof DatagramPacket)) return
    if (this.delay === 0) {
      this.packets.push(message)
      return
    }

    context.channel.pauseReads()
    await Bun.sleep(this.delay)
    this.packets.push(message)
    context.channel.resumeReads()
  }

  /**
   * Keeps the error message
   * @param context not used
   * @param error whatever was thrown
   */
  public exceptionCaught(context: HandlerContext, error: unknown): void {
    this.errors.push(error instanceof Error ? error.message : String(error))
  }

  /**
   * Resolves once this many have come in
   * @param count how many to wait for
   */
  public async waitFor(count: number): Promise<void> {
    while (this.packets.length < count) await Bun.sleep(1)
  }

  /**
   * Text of each packet so far
   */
  public texts(): string[] {
    return this.packets.map((packet: DatagramPacket): string =>
      packet.content.toString(),
    )
  }
}

/**
 * Binds a UDP socket with one handler on it
 * @param handler what goes in the pipeline
 */
const bind = async (handler: ChannelHandler): Promise<DatagramChannel> => {
  const channel = await new DatagramBootstrap()
    .options({ logger: new MemoryLogger() })
    .handler((child: Channel): void => {
      child.pipeline.addLast<ChannelHandler>('handler', handler)
    })
    .bind({ ...onThreads(), hostname })

  channels.push(channel)
  return channel
}

/**
 * UDP echo that shouts each packet back
 */
const bindEcho = (): Promise<DatagramChannel> =>
  bind({
    /**
     * Replies with the upper cased text
     * @param context used to send the reply
     * @param message a packet
     */
    channelRead: (context: HandlerContext, message: DatagramPacket): void => {
      context.writeAndFlush(
        message.reply(message.content.toString().toUpperCase()),
      )
    },
  })

afterEach(async (): Promise<void> => {
  await Promise.allSettled(
    channels
      .splice(0)
      .map((channel: Channel): Promise<void> => channel.close()),
  )
})

describe.each<number>([0, 2])(
  'DatagramBootstrap on %i threads',
  (count: number): void => {
    beforeAll((): void => {
      threads = count === 0 ? undefined : count
    })

    afterAll((): void => {
      threads = undefined
    })

    test('sends packets to one or many peers, even past a dead one', async (): Promise<void> => {
      const server = await bindEcho()
      const bound = new PacketCollector()
      const connected = new PacketCollector()
      const target: PacketAddress = server.localAddress
      const client = await bind(bound)
      const peer = await new DatagramBootstrap()
        .options({ logger: new MemoryLogger() })
        .handler((child: Channel): void => {
          child.pipeline.addLast<PacketCollector>('collector', connected)
        })
        .connect({
          hostname,
          remoteHostname: hostname,
          remotePort: target.port,
        })
      channels.push(peer)

      const gone = await Bun.udpSocket({ hostname })
      const dead: PacketAddress = { hostname, port: gone.port }
      gone.close()

      client.writeAndFlush(new DatagramPacket('ping', target))
      peer.writeAndFlush(ByteBuf.fromString('hello'))
      await Promise.all([bound.waitFor(1), connected.waitFor(1)])
      const sent: number[] = []
      for (let round = 0; round < 3; round++) {
        sent.push(
          server.sendMany(ByteBuf.fromString('tick'), [
            client.localAddress,
            dead,
            peer.localAddress,
          ]),
        )
        await Bun.sleep(10)
      }

      await Promise.all([bound.waitFor(4), connected.waitFor(4)])

      expect<number[]>(sent).toEqual([3, 3, 3])
      expect<string[]>(bound.texts()).toEqual(['PING', 'tick', 'tick', 'tick'])
      expect<PacketAddress | null | undefined>(
        bound.packets[0]?.sender,
      ).toEqual(target)
      expect<string[]>(connected.texts()).toEqual([
        'HELLO',
        'tick',
        'tick',
        'tick',
      ])
      expect<boolean>(peer.isConnected).toBe(true)
    })

    test('keeps order behind a handler that pauses reads', async (): Promise<void> => {
      const slow = new PacketCollector(1)
      const server = await bind(slow)
      const client = await bind(new PacketCollector())
      const labels = Array.from(
        { length: 20 },
        (_: unknown, index: number): string => String(index),
      )

      for (const label of labels) {
        client.write(new DatagramPacket(label, server.localAddress))
      }

      client.flush()
      await slow.waitFor(labels.length)

      expect<string[]>(slow.texts()).toEqual(labels)
    })

    test('completes a burst of packets in one read and answers them all', async (): Promise<void> => {
      const pause = new Int32Array(new SharedArrayBuffer(4))
      let started = false
      let completes = 0
      const server = await bind({
        /**
         * Holds up the first read and queues the reply
         * @param context where it goes
         * @param message a packet
         */
        channelRead: (
          context: HandlerContext,
          message: DatagramPacket,
        ): void => {
          if (!started) Atomics.wait(pause, 0, 0, 50)

          started = true
          context.write(message.reply(message.content))
        },
        /**
         * Sends the replies queued so far
         * @param context where they go
         */
        channelReadComplete: (context: HandlerContext): void => {
          completes += 1
          context.flush()
        },
      })
      const client = new PacketCollector()
      const sender = await bind(client)
      const labels = Array.from(
        { length: 20 },
        (_: unknown, index: number): string => String(index),
      )

      for (const label of labels) {
        sender.write(new DatagramPacket(label, server.localAddress))
      }

      sender.flush()
      await client.waitFor(labels.length)

      expect<string[]>(client.texts()).toEqual(labels)
      expect<number>(completes).toBeLessThan(labels.length)
    })

    test('refuses a packet with no recipient or a message it cannot send', async (): Promise<void> => {
      const collector = new PacketCollector()
      const client = await bind(collector)

      client.writeAndFlush(ByteBuf.fromString('x'))
      client.writeAndFlush({ text: 'y' })

      expect<boolean>(client.isActive).toBe(true)
      expect<string[]>(collector.errors).toEqual([
        'Recipient is missing',
        'Message type is not supported',
      ])
    })

    test('drops and counts packets past maxPendingBytes', async (): Promise<void> => {
      const server = new PacketCollector()
      const target = (await bind(server)).localAddress
      const client = await new DatagramBootstrap()
        .options({ logger: new MemoryLogger(), maxPendingBytes: 100 })
        .handler((child: Channel): void => {
          child.pipeline.addLast<PacketCollector>(
            'collector',
            new PacketCollector(),
          )
        })
        .bind({ ...onThreads(), hostname })
      channels.push(client)

      for (const label of ['a', 'b', 'c']) {
        client.write(new DatagramPacket(label.repeat(40), target))
      }

      client.flush()
      await client.flushed()
      await server.waitFor(2)

      expect<number>(client.droppedPackets).toBe(1)
      expect<boolean>(client.isActive).toBe(true)
      expect<string[]>(server.texts()).toEqual(['a'.repeat(40), 'b'.repeat(40)])

      const zeroServer = new PacketCollector()
      const zeroTarget = (await bind(zeroServer)).localAddress
      const zeroClient = await new DatagramBootstrap()
        .options({ logger: new MemoryLogger(), maxPendingBytes: 4 })
        .handler((child: Channel): void => {
          child.pipeline.addLast<PacketCollector>(
            'collector',
            new PacketCollector(),
          )
        })
        .bind({ ...onThreads(), hostname })
      channels.push(zeroClient)

      for (let index = 0; index < 6; index++) {
        zeroClient.write(new DatagramPacket(new Uint8Array(0), zeroTarget))
      }

      zeroClient.flush()
      await zeroClient.flushed()
      await zeroServer.waitFor(4)

      expect<number>(zeroClient.droppedPackets).toBe(2)
      expect<number>(zeroServer.packets.length).toBe(4)
    })

    test('drops packets past the read backlog and keeps the socket open', async (): Promise<void> => {
      const heard: string[] = []
      const errors = new PacketCollector()
      const server = await new DatagramBootstrap()
        .options({ logger: new MemoryLogger(), maxBacklogBytes: 2048 })
        .handler((child: Channel): void => {
          child.pipeline.addLast<ChannelHandler>('pauser', {
            /**
             * Notes the packet and pauses reads after the first
             * @param context gives the channel to pause
             * @param message a packet
             */
            channelRead: (
              context: HandlerContext,
              message: DatagramPacket,
            ): void => {
              heard.push(message.content.toString().charAt(0))
              if (heard.length === 1) context.channel.pauseReads()
            },
          })
          child.pipeline.addLast<PacketCollector>('errors', errors)
        })
        .bind({ ...onThreads(), hostname })
      channels.push(server)
      const client = await bind(new PacketCollector())

      for (let index = 0; index < 10; index++) {
        client.write(
          new DatagramPacket(String(index).repeat(1000), server.localAddress),
        )
      }

      client.flush()
      while (server.droppedPackets < 7) await Bun.sleep(1)
      server.resumeReads()
      client.writeAndFlush(new DatagramPacket('after', server.localAddress))
      while (heard.length < 4) await Bun.sleep(1)

      expect<boolean>(server.isActive).toBe(true)
      expect<string[]>(heard).toEqual(['0', '1', '2', 'a'])
      expect<string[]>(errors.errors).toEqual([])
    })

    test('reuses received packets unless a handler retains one', async (): Promise<void> => {
      const seen: DatagramPacket[] = []
      const texts: string[] = []
      const server = await new DatagramBootstrap()
        .options({ logger: new MemoryLogger() })
        .handler((child: Channel): void => {
          child.pipeline.addLast<ChannelHandler>('keeper', {
            /**
             * Notes each packet and keeps the first
             * @param context not used
             * @param message a packet
             */
            channelRead: (
              context: HandlerContext,
              message: DatagramPacket,
            ): void => {
              if (seen.length === 0) message.content.retain()
              seen.push(message)
              texts.push(message.content.toString())
            },
          })
        })
        .bind({ ...onThreads(), hostname, pooled: true })
      channels.push(server)
      const client = await bind(new PacketCollector())

      for (const label of ['a', 'b', 'c']) {
        client.write(new DatagramPacket(label, server.localAddress))
      }

      client.flush()
      while (texts.length < 3) await Bun.sleep(1)

      expect<string[]>(texts).toEqual(['a', 'b', 'c'])
      expect<boolean[]>([seen[0] === seen[1], seen[1] === seen[2]]).toEqual([
        false,
        !ByteBuf.debugFrames,
      ])
      expect<string | undefined>(seen[0]?.content.toString()).toBe('a')
      expect<PacketAddress | null | undefined>(seen[0]?.sender).toEqual(
        client.localAddress,
      )
    })

    test('connects to an IPv6 peer with no local address given', async (): Promise<void> => {
      const heard = new PacketCollector()
      const replies = new PacketCollector()
      const server = await new DatagramBootstrap()
        .options({ logger: new MemoryLogger() })
        .handler((child: Channel): void => {
          child.pipeline.addLast<PacketCollector>('collector', heard)
        })
        .bind({ ...onThreads(), hostname: '::1' })
      channels.push(server)

      const peer = await new DatagramBootstrap()
        .options({ logger: new MemoryLogger() })
        .handler((child: Channel): void => {
          child.pipeline.addLast<PacketCollector>('collector', replies)
        })
        .connect({
          remoteHostname: '::1',
          remotePort: server.localAddress.port,
        })
      channels.push(peer)

      peer.writeAndFlush(ByteBuf.fromString('hello'))
      await heard.waitFor(1)

      expect<string[]>(heard.texts()).toEqual(['hello'])
    })

    test('sizes the kernel buffers it is asked to and warns about one it cannot have', async (): Promise<void> => {
      const logger = new MemoryLogger()
      const channel = await new DatagramBootstrap()
        .options({ logger })
        .handler((child: Channel): void => {
          child.pipeline.addLast<PacketCollector>(
            'collector',
            new PacketCollector(),
          )
        })
        .bind({
          ...onThreads(),
          hostname,
          /**
           * Small enough for any system to grant
           */
          receiveBufferSize: 65_536,
          /**
           * More than a system lets one socket hold
           */
          sendBufferSize: 2 ** 31 - 1,
        })
      channels.push(channel)

      expect<unknown[]>(
        logger.entries.map((entry: LogEntry): unknown => [
          entry.level,
          entry.fields['kind'],
        ]),
      ).toEqual([['warn', 'send']])
    })
  },
)

test('frees its port by the time it says it closed', async () => {
  const bind = (port: number): Promise<DatagramChannel> =>
    new DatagramBootstrap()
      .handler((): void => undefined)
      .bind({ ...onThreads(), hostname, port })
  const target = await bind(0)
  channels.push(target)

  let port = 0
  for (let round = 0; round < 5; round++) {
    const channel = await bind(port)
    channels.push(channel)
    port = channel.localAddress.port
    for (let count = 0; count < 50; count++) {
      channel.writeAndFlush(new DatagramPacket('hi', target.localAddress))
    }

    const closed = channel.close()
    expect(channel.isClosed).toBe(true)
    await Promise.all([closed, channel.closed])
  }
})
