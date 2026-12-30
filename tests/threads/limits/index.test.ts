import { afterEach, describe, expect, spyOn, test } from 'bun:test'
import { connect, type Socket } from 'node:net'
import { connect as connectSecure, type TLSSocket } from 'node:tls'

import {
  ByteBuf,
  type HandlerContext,
  InboundHandlerAdapter,
} from '../../../src/index.ts'
import {
  Runtime,
  type RuntimeThread,
  type RuntimeThreadOptions,
} from '../../../src/runtime/index.ts'
import {
  ServerBootstrap,
  type ServerChannel,
  type ServerOptions,
} from '../../../src/tcp/index.ts'
import type { Channel } from '../../../src/channel/index.ts'
import {
  DatagramBootstrap,
  type DatagramChannel,
  DatagramPacket,
} from '../../../src/udp/index.ts'
import {
  type UpgradeVerdict,
  WebSocketBootstrap,
} from '../../../src/websocket/index.ts'
import { createCertificate } from '../../fixtures/certificate/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'

const hostname = '127.0.0.1'
const open: { close(): Promise<void> }[] = []

/**
 * Remembers what to close after the test
 * @param closable a server or channel
 */
const keep = <Closable extends { close(): Promise<void> }>(
  closable: Closable,
): Closable => {
  open.push(closable)
  return closable
}

/**
 * Waits for the check to pass
 * @param check what to wait for
 */
const until = async (check: () => boolean): Promise<void> => {
  const deadline = performance.now() + 4000
  while (!check()) {
    if (performance.now() > deadline) throw new Error('Timed out')
    await Bun.sleep(5)
  }
}

/**
 * Remembers what one connection did
 * @class
 */
class RecordingHandler extends InboundHandlerAdapter {
  /**
   * Connections so far
   */
  public readonly channels: Channel[]

  /**
   * Bytes received so far
   */
  public received: number

  /**
   * Errors that came through
   */
  public readonly errors: unknown[]

  /**
   * Starts with nothing
   */
  public constructor() {
    super()

    this.channels = []
    this.received = 0
    this.errors = []
  }

  /**
   * Notes a connection
   * @param context the connection
   */
  public override channelActive(context: HandlerContext): void {
    this.channels.push(context.channel)
  }

  /**
   * Counts what arrived
   * @param _ the connection
   * @param message bytes
   */
  public override channelRead(_: HandlerContext, message: unknown): void {
    this.received += (message as ByteBuf).readableBytes
  }

  /**
   * Notes an error
   * @param _ the connection
   * @param error what went wrong
   */
  public override exceptionCaught(_: HandlerContext, error: unknown): void {
    this.errors.push(error)
  }
}

/**
 * TCP server on one thread
 * @param handler shared by every connection
 * @param options anything besides the thread
 */
const listen = async (
  handler: RecordingHandler,
  options: ServerOptions = {},
): Promise<ServerChannel> =>
  keep(
    await new ServerBootstrap()
      .options({ threads: 1, ...options })
      .childOptions({
        logger: new MemoryLogger(),
        maxPendingBytes: 16 * 1024 * 1024,
      })
      .childHandler((channel: Channel): void => {
        channel.pipeline.addLast<RecordingHandler>('recorder', handler)
      })
      .bind({ hostname, port: 0 }),
  )

/**
 * Plain TCP client
 * @param port where the server listens
 */
const dial = async (port: number): Promise<Socket> => {
  const socket = connect({ host: hostname, port, allowHalfOpen: true })
  const connected = Promise.withResolvers<undefined>()
  socket.once('connect', (): void => {
    connected.resolve(undefined)
  })
  socket.on('error', (): void => undefined)

  await connected.promise
  return socket
}

/**
 * TLS client that doesn't check certificates
 * @param port where the server listens
 */
const secureNow = (port: number): TLSSocket => {
  const socket = connectSecure({
    host: hostname,
    port,
    rejectUnauthorized: false,
  })

  socket.on('error', (): void => undefined)
  return socket
}

/**
 * TLS client that finished its handshake
 * @param port where the server listens
 */
const secure = async (port: number): Promise<TLSSocket> => {
  const socket = secureNow(port)
  const connected = Promise.withResolvers<undefined>()
  socket.once('secureConnect', (): void => {
    connected.resolve(undefined)
  })

  await connected.promise
  return socket
}

/**
 * Runs with every thread that's spawned in reach
 * @param run gets the threads
 */
const withThreads = async (
  run: (threads: readonly RuntimeThread[]) => Promise<void>,
): Promise<void> => {
  const threads: RuntimeThread[] = []
  const spawn = Runtime.current.spawnThread.bind(Runtime.current)
  const spy = spyOn(Runtime.current, 'spawnThread').mockImplementation(
    (options: RuntimeThreadOptions): RuntimeThread => {
      const thread = spawn(options)
      threads.push(thread)
      return thread
    },
  )

  try {
    await run(threads)
  } finally {
    spy.mockRestore()
  }
}

/**
 * Asks for an upgrade
 * @param client plain TCP client
 * @param path what it asks for
 */
const ask = (client: Socket, path: string): void => {
  client.write(
    [
      `GET ${path} HTTP/1.1`,
      `Host: ${hostname}`,
      'Upgrade: websocket',
      'Connection: Upgrade',
      'Sec-WebSocket-Version: 13',
      'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
      '\r\n',
    ].join('\r\n'),
  )
}

afterEach(async (): Promise<void> => {
  for (const closable of open.splice(0).reverse()) await closable.close()
})

describe('Connection thread limits', (): void => {
  test('hold two full bursts for a client that stopped reading', async (): Promise<void> => {
    const handler = new RecordingHandler()
    const server = await listen(handler)
    const client = await dial(server.port)
    client.pause()
    await until((): boolean => handler.channels.length === 1)

    const [channel] = handler.channels
    const burst = new Uint8Array(16 * 1024 * 1024)
    channel?.writeAndFlush(burst)
    await Bun.sleep(0)
    channel?.writeAndFlush(burst)
    await Bun.sleep(300)

    let received = 0
    client.on('data', (bytes: Buffer): void => {
      received += bytes.length
    })
    client.resume()
    await until((): boolean => received === burst.length * 2)
    client.destroy()

    expect<unknown[]>(handler.errors).toEqual([])
  })

  test('drop what was held once the server hangs up', async (): Promise<void> => {
    const handler = new RecordingHandler()
    const server = await listen(handler)
    const client = await dial(server.port)
    await until((): boolean => handler.channels.length === 1)

    const [channel] = handler.channels
    channel?.pauseReads()
    client.write(new Uint8Array(4 * 1024 * 1024))
    await Bun.sleep(100)
    await channel?.close()
    await Bun.sleep(50)
    client.destroy()

    expect<number>(handler.received).toBe(0)
    expect<unknown[]>(handler.errors).toEqual([])
  })

  test('close without waiting on clients that never hang up', async (): Promise<void> => {
    const handler = new RecordingHandler()
    const server = await listen(handler)
    const client = await dial(server.port)
    await until((): boolean => handler.channels.length === 1)

    const started = performance.now()
    await server.close()
    const took = performance.now() - started
    client.destroy()

    expect<number>(took).toBeLessThan(2500)
  })
})

describe('Connection threads that die', (): void => {
  test('give back each place once', async (): Promise<void> => {
    await withThreads(async (threads): Promise<void> => {
      const handler = new RecordingHandler()
      const server = await listen(handler, {
        maxConnections: 2,
        tls: await createCertificate(),
      })
      const first = await secure(server.port)
      await until((): boolean => handler.channels.length === 1)
      await threads[0]?.terminate()
      await until((): boolean => server.connections === 0)
      first.destroy()

      const clients: TLSSocket[] = []
      await until((): boolean => {
        clients.push(secureNow(server.port))
        return server.connections >= 2
      })
      await Bun.sleep(200)
      const inside = server.connections
      for (const client of clients) client.destroy()

      expect<number>(inside).toBe(2)
    })
  })

  test('let UDP sends go on through the ones that are left', async (): Promise<void> => {
    await withThreads(async (threads): Promise<void> => {
      const handler = new RecordingHandler()
      const server = keep(
        await new DatagramBootstrap()
          .options({ logger: new MemoryLogger() })
          .handler((channel: DatagramChannel): void => {
            channel.pipeline.addLast<RecordingHandler>('recorder', handler)
          })
          .bind({ hostname, threads: 1 }),
      )
      const recipient = { hostname, port: 9 }
      const stopped = threads[0]?.terminate()
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 200)
      for (let count = 0; count < 10_000; count++) {
        server.write(
          new DatagramPacket(ByteBuf.wrap(new Uint8Array(1200)), recipient),
        )
        if (count % 50 === 0) server.flushNow()
      }

      server.flushNow()

      await stopped
      await until((): boolean => threads.length === 2)
      await until((): boolean => server.pendingBytes === 0)
      expect<boolean>(server.isActive).toBe(true)
    })
  })
})

describe('WebSocket connection threads', (): void => {
  test('close without waiting on clients that ignore the goodbye', async (): Promise<void> => {
    const server = keep(
      await new WebSocketBootstrap()
        .options({ threads: 1 })
        .childHandler((): void => undefined)
        .bind({ hostname, port: 0 }),
    )
    const client = await dial(server.port)
    ask(client, '/')
    await until((): boolean => server.connections === 1)

    const started = performance.now()
    await server.close()
    const took = performance.now() - started
    client.destroy()

    expect<number>(took).toBeLessThan(2500)
  })

  test('carry on after an upgrade hook hands out a broken header', async (): Promise<void> => {
    const server = keep(
      await new WebSocketBootstrap()
        .options({
          threads: 1,
          maxConnections: 1,
          upgrade: (request: Request): UpgradeVerdict =>
            request.url.endsWith('/broken')
              ? { accept: true, headers: { 'x-name': 'a\u0001b' } }
              : { accept: true },
        })
        .childOptions({ logger: new MemoryLogger() })
        .childHandler((): void => undefined)
        .bind({ hostname, port: 0 }),
    )
    const broken = await dial(server.port)
    ask(broken, '/broken')
    await new Promise<void>((resolve: () => void): void => {
      broken.once('data', resolve)
    })
    broken.destroy()

    await until((): boolean => server.connections === 0)
    const client = await dial(server.port)
    const answer = new Promise<string>(
      (resolve: (text: string) => void): void => {
        client.once('data', (bytes: Buffer): void => {
          resolve(bytes.toString())
        })
      },
    )
    ask(client, '/')

    expect<string>(await answer).toStartWith('HTTP/1.1 101')
    client.destroy()
  })
})
