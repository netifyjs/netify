import { afterEach, describe, expect, test } from 'bun:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  Bootstrap,
  ServerBootstrap,
  type BindOptions,
  type ClientOptions,
  type ConnectOptions,
  type ServerOptions,
} from '../../src/bootstrap/index.ts'
import {
  ChannelInitializer,
  type Channel,
  type HandlerContext,
  type InboundHandler,
  type ServerChannel,
} from '../../src/channel/index.ts'
import { createCertificate } from '../fixtures/certificate/index.ts'
import { Collector } from '../fixtures/collector/index.ts'
import { EchoHandler } from '../fixtures/handlers/index.ts'
import { MemoryLogger } from '../fixtures/logger/index.ts'

/**
 * A connected client and what it has read
 */
type Client = {
  /**
   * Client side of the connection
   */
  readonly channel: Channel

  /**
   * Gathers the bytes it reads
   */
  readonly collector: Collector
}

const hostname = '127.0.0.1'
const servers: ServerChannel[] = []
const clients: Channel[] = []

/**
 * Starts a server and remembers it for teardown
 * @param bootstrap configured server to start
 * @param address random TCP port unless given
 */
const bind = async (
  bootstrap: ServerBootstrap,
  address: BindOptions = { hostname, port: 0 },
): Promise<ServerChannel> => {
  const server = await bootstrap.bind(address)

  servers.push(server)
  return server
}

/**
 * Server that echoes whatever it reads
 * @param options extra server settings
 * @param address where to listen
 */
const echoServer = (
  options: ServerOptions = {},
  address?: BindOptions,
): Promise<ServerChannel> =>
  bind(
    new ServerBootstrap()
      .options(options)
      .childHandler<ChannelInitializer<Channel>>(
        new ChannelInitializer<Channel>((channel: Channel): void => {
          channel.pipeline.addLast<EchoHandler>('echo', new EchoHandler())
        }),
      ),
    address,
  )

/**
 * Opens a client with a Collector on the end
 * @param address where the server is listening
 * @param options extra client settings
 */
const connect = async (
  address: ConnectOptions,
  options: ClientOptions = {},
): Promise<Client> => {
  const collector = new Collector()

  const channel = await new Bootstrap()
    .options({ ...options, logger: new MemoryLogger() })
    .handler((child: Channel): void => {
      child.pipeline.addLast<Collector>('collector', collector)
    })
    .connect(address)
  clients.push(channel)
  return { channel, collector }
}

/**
 * Sends some text and reads the same amount back
 * @param client an open client
 * @param text what to send
 */
const roundTrip = async (client: Client, text: string): Promise<string> => {
  await client.channel.writeAndFlush(new TextEncoder().encode(text))
  return client.collector.text(text.length)
}

/**
 * Some bytes that aren't all the same
 * @param size how many
 */
const pattern = (size: number): Uint8Array =>
  new Uint8Array(size).map((_: number, index: number): number => index % 251)

afterEach(async (): Promise<void> => {
  await Promise.allSettled(
    clients.splice(0).map((channel: Channel): Promise<void> => channel.close()),
  )
  await Promise.allSettled(
    servers
      .splice(0)
      .map((server: ServerChannel): Promise<void> => server.close()),
  )
})

describe('Bootstrap', (): void => {
  test('echoes bytes over TCP', async (): Promise<void> => {
    const server = await echoServer()
    const client = await connect({ hostname, port: server.port })

    expect<string>(await roundTrip(client, 'hello')).toBe('hello')
    expect<string>(client.channel.remoteAddress).toBe(hostname)
    expect<number>(client.channel.remotePort).toBe(server.port)
  })

  test('echoes bytes over TLS and Unix sockets', async (): Promise<void> => {
    const certificate = await createCertificate()
    const directory = await mkdtemp(join(tmpdir(), 'netify-'))
    const unix = join(directory, 'server.sock')

    try {
      const secure = await echoServer({ tls: certificate })
      const local = await echoServer({}, { unix })
      const overTls = await connect(
        { hostname, port: secure.port },
        { tls: { ca: certificate.cert, serverName: 'localhost' } },
      )
      const overUnix = await connect({ unix })

      expect<string>(await roundTrip(overTls, 'secret')).toBe('secret')
      expect<string>(await roundTrip(overUnix, 'local')).toBe('local')
      expect<() => number>((): number => local.port).toThrow(
        'Server has no port',
      )
    } finally {
      await rm(directory, { recursive: true, force: true })
    }
  })

  test('tracks children and closes them with the server, even mid setup', async (): Promise<void> => {
    const accepted = new Collector()
    const server = await bind(
      new ServerBootstrap().childHandler((channel: Channel): void => {
        channel.pipeline.addLast<Collector>('collector', accepted)
      }),
    )
    const first = await connect({ hostname, port: server.port })
    const second = await connect({ hostname, port: server.port })
    while (server.channels.length < 2) await Bun.sleep(1)

    await first.channel.close()
    await accepted.inactive
    await Bun.sleep(0)
    const tracked = server.channels.length
    await server.close()
    await second.collector.inactive

    expect<number>(tracked).toBe(1)
    expect<boolean>(server.isOpen).toBe(false)

    const events: string[] = []
    const slow = await bind(
      new ServerBootstrap().childHandler(
        async (channel: Channel): Promise<void> => {
          await Bun.sleep(events.length === 0 ? 0 : 200)
          channel.pipeline.addLast<InboundHandler>('slow', {
            /**
             * Notes the child going live
             */
            channelActive: (): void => {
              events.push('active')
            },
            /**
             * Takes a while to wind down
             */
            channelInactive: async (): Promise<void> => {
              await Bun.sleep(30)
              events.push('inactive')
            },
          })
        },
      ),
    )
    const ready = await connect({ hostname, port: slow.port })
    while (events.length === 0) await Bun.sleep(1)
    const early = await connect({ hostname, port: slow.port })
    await Bun.sleep(20)

    const settling = slow.channels.length
    await slow.close()
    await Promise.all([ready.channel.closed, early.channel.closed])

    expect<number>(settling).toBe(2)
    expect<string[]>(events).toEqual(['active', 'inactive'])
    expect<number>(slow.channels.length).toBe(0)
  })

  test('delivers a large write under backpressure', async (): Promise<void> => {
    const payload = pattern(8 * 1024 * 1024)
    const writable: boolean[] = []
    const server = await bind(
      new ServerBootstrap()
        .childOptions({
          /**
           * Go unwritable past 1 MiB queued
           */
          highWaterMark: 1024 * 1024,
          /**
           * Writable again once it drains to 512 KiB
           */
          lowWaterMark: 512 * 1024,
        })
        .childHandler((channel: Channel): void => {
          channel.pipeline.addLast<InboundHandler>('writer', {
            /**
             * Floods the client as soon as it connects
             */
            channelActive: (): void => {
              void channel.writeAndFlush(payload)
            },
            /**
             * Notes each flip in writability
             */
            channelWritabilityChanged: (): void => {
              writable.push(channel.isWritable)
            },
          })
        }),
    )
    const { collector } = await connect({ hostname, port: server.port })

    const received = await collector.waitFor(payload.length)

    expect<boolean>(Bun.deepEquals(received, payload)).toBe(true)
    expect<boolean[]>(writable.slice(0, 2)).toEqual([false, true])
  })

  test('keeps order behind a slow handler', async (): Promise<void> => {
    const payload = pattern(2 * 1024 * 1024)
    const received = new Collector()
    const server = await bind(
      new ServerBootstrap().childHandler((channel: Channel): void => {
        channel.pipeline
          .addLast<InboundHandler>('slow', {
            /**
             * Sits on each chunk before passing it on
             * @param context where to pass it
             * @param message chunk that came in
             */
            channelRead: async (
              context: HandlerContext,
              message: unknown,
            ): Promise<void> => {
              await Bun.sleep(1)
              await context.fireChannelRead(message)
            },
          })
          .addLast<Collector>('collector', received)
      }),
    )
    const { channel } = await connect({ hostname, port: server.port })

    await channel.writeAndFlush(payload)
    const bytes = await received.waitFor(payload.length)

    expect<boolean>(Bun.deepEquals(bytes, payload)).toBe(true)
  })

  test('turns away extra connections and closes quiet ones', async (): Promise<void> => {
    const server = await bind(
      new ServerBootstrap()
        .options({ maxConnectionsPerAddress: 1 })
        .childOptions({ idleTimeout: 1000, logger: new MemoryLogger() })
        .childHandler((): void => {
          return
        }),
    )
    const first = await connect({ hostname, port: server.port })

    await connect({ hostname, port: server.port }).then(
      (client: Client): Promise<void> => client.channel.closed,
      (): void => undefined,
    )
    const count = server.channels.length
    const active = first.channel.isActive
    await first.channel.closed

    expect<number>(count).toBe(1)
    expect<boolean>(active).toBe(true)
    expect<boolean>(first.channel.isActive).toBe(false)
  }, 5000)
})
