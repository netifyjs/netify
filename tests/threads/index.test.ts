import { afterEach, describe, expect, spyOn, test } from 'bun:test'
import { createSocket, type RemoteInfo } from 'node:dgram'
import { networkInterfaces } from 'node:os'

import {
  type HandlerContext,
  InboundHandlerAdapter,
} from '../../src/channel/index.ts'
import {
  Runtime,
  type RuntimeThread,
  type RuntimeThreadOptions,
} from '../../src/runtime/index.ts'
import { Bootstrap, ServerBootstrap } from '../../src/tcp/index.ts'
import {
  DatagramBootstrap,
  type DatagramChannel,
  DatagramPacket,
  type PacketAddress,
} from '../../src/udp/index.ts'
import { WebSocketBootstrap } from '../../src/websocket/index.ts'
import { MemoryLogger } from '../fixtures/logger/index.ts'
import { caught } from '../fixtures/rejection/index.ts'

const hostname = '127.0.0.1'
const spawn = Runtime.current.spawnThread.bind(Runtime.current)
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
 * Runs with every thread that's spawned in reach
 * @param run gets the threads
 */
const withThreads = async (
  run: (threads: readonly RuntimeThread[]) => Promise<void>,
): Promise<void> => {
  const threads: RuntimeThread[] = []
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
 * Remembers who it heard from and answers them
 * @class
 */
class PeerHandler extends InboundHandlerAdapter {
  /**
   * Sender of each packet
   */
  public readonly senders: PacketAddress[]

  /**
   * Nobody yet
   */
  public constructor() {
    super()

    this.senders = []
  }

  /**
   * Answers a packet
   * @param context the socket
   * @param message a packet
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!(message instanceof DatagramPacket) || message.sender === null) return

    this.senders.push(message.sender)
    context.writeAndFlush(
      new DatagramPacket(message.content.copy(), message.sender),
    )
  }
}

/**
 * UDP server on two threads
 * @param handler hears about packets
 * @param local interface to bind
 */
const listen = async (
  handler: PeerHandler,
  local: string = hostname,
): Promise<DatagramChannel> =>
  keep(
    await new DatagramBootstrap()
      .options({ logger: new MemoryLogger() })
      .handler((channel: DatagramChannel): void => {
        channel.pipeline.addLast<PeerHandler>('peers', handler)
      })
      .bind({ hostname: local, threads: 2 }),
  )

/**
 * Plain UDP client
 */
const player = async (): Promise<{
  readonly send: (text: string, port: number, to?: string) => void
  readonly port: number
  readonly received: string[]
}> => {
  const socket = createSocket('udp4')
  const received: string[] = []
  socket.on('message', (message: Buffer, from: RemoteInfo): void => {
    received.push(`${message.toString()} from ${from.address}`)
  })

  const bound = Promise.withResolvers<undefined>()
  socket.bind(0, (): void => {
    socket.setBroadcast(true)
    bound.resolve(undefined)
  })
  await bound.promise
  open.push({
    close: async (): Promise<void> => {
      socket.close()
      await Promise.resolve()
    },
  })

  return {
    send: (text: string, port: number, to: string = hostname): void => {
      socket.send(text, port, to)
    },
    port: socket.address().port,
    received,
  }
}

afterEach(async (): Promise<void> => {
  for (const closable of open.splice(0).reverse()) await closable.close()
})

describe('Connection threads', (): void => {
  test('outlive errors of their own', async (): Promise<void> => {
    const script = new URL('../fixtures/survivor/index.ts', import.meta.url)
    const survivor = Bun.spawn(['bun', script.pathname], { stdout: 'pipe' })

    expect<string>(await new Response(survivor.stdout).text()).toBe(
      'still here Error: Rejected Error: Thrown\n',
    )
    expect<number>(await survivor.exited).toBe(0)
  })

  test('share UDP peers and answer from the port they wrote to', async (): Promise<void> => {
    const handler = new PeerHandler()
    const server = await listen(handler)
    const players = await Promise.all(Array.from({ length: 32 }, player))
    const { port } = server.localAddress

    for (const { send } of players) send('hello', port)
    await until((): boolean =>
      players.every(({ received }): boolean => received.length === 1),
    )

    const everyone = players.map(({ port }): PacketAddress => ({
      hostname,
      port,
    }))
    const sent = server.sendMany(new TextEncoder().encode('tick'), everyone)
    await until((): boolean =>
      players.every(({ received }): boolean => received.length === 2),
    )

    expect<number>(sent).toBe(32)
    expect<string[][]>(players.map(({ received }) => received)).toEqual(
      players.map((): string[] => [
        `hello from ${hostname}`,
        `tick from ${hostname}`,
      ]),
    )
    expect<number>(handler.senders.length).toBe(32)
  })

  test('hear a broadcast once and answer on every address', async (): Promise<void> => {
    const handler = new PeerHandler()
    const server = await listen(handler, '0.0.0.0')
    const { port } = server.localAddress
    const { send, received } = await player()
    const [outside] = Object.values(networkInterfaces())
      .flatMap((entries) => entries ?? [])
      .filter((entry): boolean => entry.family === 'IPv4' && !entry.internal)
    const addresses =
      outside === undefined ? [hostname] : [hostname, outside.address]

    for (const address of addresses) {
      send('hello', port, address)
      await until((): boolean => received.includes(`hello from ${address}`))
    }

    send('anyone', port, '255.255.255.255')
    await Bun.sleep(100)
    expect<number>(handler.senders.length).toBeLessThanOrEqual(
      addresses.length + 1,
    )
  })

  test('keep a UDP server going while one of them restarts', async (): Promise<void> => {
    await withThreads(async (threads): Promise<void> => {
      const handler = new PeerHandler()
      const server = await listen(handler)
      const { port } = server.localAddress
      const { send, received } = await player()

      await threads[0]?.terminate()
      await until((): boolean => threads.length === 3)
      await until((): boolean => {
        send('hello', port)
        return received.length > 0
      })

      expect<boolean>(server.isActive).toBe(true)
    })
  })

  test('let go of clients that came in as the server closed', async (): Promise<void> => {
    const closings: Promise<void>[] = []
    for (let round = 0; round < 3; round++) {
      const tcp = await new ServerBootstrap()
        .options({ threads: 1 })
        .childHandler((): void => undefined)
        .bind({ hostname, port: 0 })
      const web = await new WebSocketBootstrap()
        .options({ threads: 1 })
        .childHandler((): void => undefined)
        .bind({ hostname, port: 0 })

      const client = await new Bootstrap()
        .handler((): void => undefined)
        .connect({ hostname, port: tcp.port })
      const socket = new WebSocket(`ws://${hostname}:${String(web.port)}`)
      await new Promise<void>((resolve): void => {
        socket.onopen = (): void => {
          resolve()
        }
      })
      closings.push(tcp.close(), web.close(), client.closed)
    }

    await Promise.all(closings)
    expect<number>(closings.length).toBe(9)
  })

  test('say what they hold and how busy they are', async (): Promise<void> => {
    await withThreads(async (threads): Promise<void> => {
      const server = keep(
        await new ServerBootstrap()
          .options({ threads: 2 })
          .childOptions({ logger: new MemoryLogger() })
          .childHandler((): void => undefined)
          .bind({ hostname, port: 0 }),
      )
      const client = await new Bootstrap()
        .handler((): void => undefined)
        .connect({ hostname, port: server.port })
      const udp = await listen(new PeerHandler())
      const probe = server.probe()
      await until((): boolean => server.connections === 1)
      await until((): boolean =>
        [...probe.threads(), ...udp.probe().threads()].every(
          ({ load }): boolean => load !== null,
        ),
      )

      const [connection] = probe.connections()
      const holder = connection?.read(1).thread ?? -1
      const before = probe.threads()
      await threads[holder]?.terminate()
      await until((): boolean => server.connections === 0)
      await client.closed
      await until((): boolean =>
        probe.threads().every(({ isRunning }): boolean => isRunning),
      )

      expect<(number | null)[]>(
        before.map(({ connections }) => connections),
      ).toEqual([0, 1].map((slot): number => (slot === holder ? 1 : 0)))
      expect<number[]>(probe.threads().map(({ restarts }) => restarts)).toEqual(
        [0, 1].map((slot): number => (slot === holder ? 1 : 0)),
      )
      expect<(number | null)[]>(
        udp
          .probe()
          .threads()
          .map(({ connections }) => connections),
      ).toEqual([null, null])
    })
  })

  test('refuse a taken UDP port and a bad count', async (): Promise<void> => {
    const server = await listen(new PeerHandler())
    const again = new DatagramBootstrap().handler((): void => undefined)
    const { port } = server.localAddress

    const taken = await caught(again.bind({ hostname, port, threads: 2 }))
    const none = await caught(again.bind({ hostname, threads: 0 }))

    expect<string>(taken.message).toBe('Bind failed')
    expect<string>(none.message).toBe('Thread count is invalid')
    expect((): unknown =>
      new ServerBootstrap().options({ threads: 1.5 }),
    ).toThrow('Thread count is invalid')
  })
})
