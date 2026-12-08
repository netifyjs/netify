import { afterEach, describe, expect, test } from 'bun:test'

import {
  Bootstrap,
  ReconnectingClient,
  ServerBootstrap,
  type ConnectOptions,
  type ServerChannel,
} from '../../../src/bootstrap/index.ts'
import { AttributeKey, type Channel } from '../../../src/channel/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'
import { caught } from '../../fixtures/rejection/index.ts'

const hostname = '127.0.0.1'
const servers: ServerChannel[] = []
const clients: ReconnectingClient[] = []

/**
 * Server that accepts anything and gets cleaned up afterwards
 */
const listen = async (): Promise<ServerChannel> => {
  const server = await new ServerBootstrap()
    .childOptions({ logger: new MemoryLogger() })
    .childHandler((): void => {
      return
    })
    .bind({ hostname, port: 0 })

  servers.push(server)
  return server
}

/**
 * Bare client bootstrap with a quiet logger
 */
const createBootstrap = (): Bootstrap =>
  new Bootstrap().options({ logger: new MemoryLogger() }).handler((): void => {
    return
  })

/**
 * Grabs a port then closes it so nothing's listening there
 */
const freePort = async (): Promise<number> => {
  const server = await listen()
  const port = server.port

  await server.close()
  return port
}

afterEach(async (): Promise<void> => {
  await Promise.allSettled(
    clients
      .splice(0)
      .map((client: ReconnectingClient): Promise<void> => client.stop()),
  )
  await Promise.allSettled(
    servers
      .splice(0)
      .map((server: ServerChannel): Promise<void> => server.close()),
  )
})

describe('ReconnectingClient', (): void => {
  test('reconnects after a drop and ignores a stale connect after a restart', async (): Promise<void> => {
    const server = await listen()
    const events: string[] = []
    const client = new ReconnectingClient(
      createBootstrap(),
      { hostname, port: server.port },
      { initialDelay: 5, jitter: 0 },
      {
        /**
         * Notes each connect
         */
        onConnect: (): void => {
          events.push('connect')
        },
        /**
         * Notes each drop
         */
        onDisconnect: (): void => {
          events.push('disconnect')
        },
      },
    )
    clients.push(client)

    const first = await client.start()
    while (server.channels.length === 0) await Bun.sleep(1)
    await Promise.all(
      server.channels.map((child: Channel): Promise<void> => child.close()),
    )
    await first.closed
    const second = await client.waitForChannel()
    await client.stop()
    await Bun.sleep(30)

    expect<boolean>(second !== first).toBe(true)
    expect<boolean>(second.isActive).toBe(false)
    expect<Channel | null>(client.channel).toBeNull()
    expect<string[]>(events).toEqual(['connect', 'disconnect', 'connect'])
    expect<string>((await caught(client.waitForChannel())).message).toBe(
      'Client is stopped',
    )

    const other = await listen()
    const connected: Channel[] = []
    const restarting = new ReconnectingClient(
      new Bootstrap()
        .options({ logger: new MemoryLogger() })
        .handler((): void => {
          return
        }),
      { hostname, port: other.port },
      {},
      {
        /**
         * Keeps every channel the client took on
         * @param channel the new connection
         */
        onConnect: (channel: Channel): void => {
          connected.push(channel)
        },
      },
    )
    clients.push(restarting)

    const stale = caught(restarting.start())
    await restarting.stop()
    await stale
    const current = await restarting.start()
    await Bun.sleep(100)

    expect<Channel[]>(connected).toEqual([current])
    expect<number>(other.channels.length).toBe(1)
  })

  test('redirects to a new server and keeps its attributes across connections', async (): Promise<void> => {
    const first = await listen()
    const second = await listen()
    const key = new AttributeKey<string>('test:note')
    const client = new ReconnectingClient(createBootstrap(), {
      hostname,
      port: first.port,
    })
    clients.push(client)

    const before = await client.start()
    client.attributes.set<string>(key, 'kept')
    client.redirect({ hostname, port: second.port })
    const after = await client.waitForChannel()
    await before.closed

    expect<boolean>(after !== before).toBe(true)
    expect<ReconnectingClient | null>(ReconnectingClient.of(after)).toBe(client)
    expect<ConnectOptions>(client.target).toEqual({
      hostname,
      port: second.port,
    })
    expect<string | null>(client.attributes.get<string>(key)).toBe('kept')
    while (second.channels.length === 0) await Bun.sleep(1)
    expect<number>(second.channels.length).toBe(1)

    await client.stop()
    expect<() => void>((): void => {
      client.redirect({ hostname, port: first.port })
    }).toThrow('Client is stopped')
  })

  test('backs off and gives up, counting connections that close at once', async (): Promise<void> => {
    const port = await freePort()
    const delays: number[] = []
    const client = new ReconnectingClient(
      createBootstrap(),
      { hostname, port },
      { initialDelay: 2, factor: 2, jitter: 0, maxAttempts: 3 },
      {
        /**
         * Keeps the backoff delays to check later
         */
        onRetry: (attempt: number, delay: number): void => {
          delays.push(delay)
        },
      },
    )
    clients.push(client)

    const error = await caught(client.start())
    const again = await caught(client.start())

    expect<string>(error.message).toBe('Reconnect gave up')
    expect<string>(again.message).toBe('Reconnect gave up')
    expect<number[]>(delays).toEqual([2, 4, 8, 2, 4, 8])
    expect<boolean>(client.isRunning).toBe(false)

    const slammed: number[] = []
    const door = Bun.listen({
      hostname,
      port: 0,
      socket: {
        /**
         * Hangs up straight away
         * @param socket the new connection
         */
        open: (socket): void => {
          socket.end()
        },
        /**
         * Nothing is read
         */
        data: (): void => undefined,
      },
    })
    const knocking = new ReconnectingClient(
      createBootstrap(),
      { hostname, port: door.port },
      { initialDelay: 2, factor: 2, jitter: 0, maxAttempts: 3 },
      {
        /**
         * Keeps the backoff delays to check later
         */
        onRetry: (attempt: number, delay: number): void => {
          slammed.push(delay)
        },
      },
    )
    clients.push(knocking)

    await knocking.start()
    while (knocking.isRunning) await Bun.sleep(5)
    door.stop(true)

    expect<number[]>(slammed).toEqual([2, 4, 8])
  })
})
