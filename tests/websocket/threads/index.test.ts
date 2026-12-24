import { afterEach, describe, expect, spyOn, test } from 'bun:test'

import {
  InboundHandlerAdapter,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import {
  BinaryWebSocketFrame,
  TextWebSocketFrame,
} from '../../../src/codec/index.ts'
import { Runtime } from '../../../src/runtime/index.ts'
import type {
  RuntimeThread,
  RuntimeThreadOptions,
} from '../../../src/runtime/types/index.ts'
import {
  WebSocketBootstrap,
  WebSocketChannel,
  type WebSocketServer,
} from '../../../src/websocket/index.ts'
import { MemoryLogger, type LogEntry } from '../../fixtures/logger/index.ts'
import { caught } from '../../fixtures/rejection/index.ts'

const servers: WebSocketServer[] = []

/**
 * Puts players in one room and passes their messages to everyone else
 * @class
 */
class ChatHandler extends InboundHandlerAdapter {
  /**
   * Characters received so far
   */
  public received: number

  /**
   * Starts with nothing received
   */
  public constructor() {
    super()

    this.received = 0
  }

  /**
   * Joins the room
   * @param context the new player
   */
  public override channelActive(context: HandlerContext): void {
    if (context.channel instanceof WebSocketChannel) {
      context.channel.subscribe('room')
    }
  }

  /**
   * Passes a message on
   * @param context who sent it
   * @param message a text frame
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!(message instanceof TextWebSocketFrame)) return

    const text = message.text()
    this.received += text.length
    if (context.channel instanceof WebSocketChannel && text.length < 100) {
      context.channel.publish('room', text)
    }
  }
}

/**
 * Sends back the middle and the end of every message
 * @class
 */
class CutHandler extends InboundHandlerAdapter {
  /**
   * Cuts a message up and sends two of the parts
   * @param context who sent it
   * @param message a binary frame
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!(message instanceof BinaryWebSocketFrame)) return

    context.write(message.content.slice(2, 2))
    context.writeAndFlush(message.content.slice(4, 2))
  }
}

/**
 * Starts a server on two threads
 * @param handler shared by every player
 * @param logger hears about dead threads
 * @param port where to listen
 */
const start = async (
  handler: InboundHandlerAdapter = new ChatHandler(),
  logger: MemoryLogger = new MemoryLogger(),
  port = 0,
): Promise<WebSocketServer> => {
  const server = await new WebSocketBootstrap()
    .options({ threads: 2 })
    .childOptions({ logger, maxPendingBytes: 64 * 1024 * 1024 })
    .childHandler((channel: WebSocketChannel): void => {
      channel.pipeline.addLast<InboundHandlerAdapter>('chat', handler)
    })
    .bind({ hostname: '127.0.0.1', port })

  servers.push(server)
  return server
}

/**
 * Connects a player and collects what they're sent
 * @param port where the server listens
 */
const join = async (
  port: number,
): Promise<{ readonly socket: WebSocket; readonly received: string[] }> => {
  const socket = new WebSocket(`ws://127.0.0.1:${String(port)}`)
  const received: string[] = []
  socket.onmessage = (event: MessageEvent<string>): void => {
    received.push(event.data)
  }

  const opened = Promise.withResolvers<undefined>()
  socket.onopen = (): void => {
    opened.resolve(undefined)
  }
  await opened.promise
  return { socket, received }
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

afterEach(async (): Promise<void> => {
  await Promise.all(
    servers
      .splice(0)
      .map((server: WebSocketServer): Promise<void> => server.close()),
  )
})

describe('ThreadServer', (): void => {
  test('publishes to players on every thread once', async (): Promise<void> => {
    const server = await start()
    const players = await Promise.all(
      Array.from({ length: 16 }, () => join(server.port)),
    )
    await until((): boolean => server.subscriberCount('room') === 16)

    players[0]?.socket.send('hello')
    await until((): boolean =>
      players.slice(1).every(({ received }): boolean => received.length > 0),
    )
    server.publish('room', 'tick')
    await until((): boolean =>
      players.every(({ received }): boolean => received.includes('tick')),
    )

    expect<string[][]>(
      players.map(({ received }): string[] => received),
    ).toEqual(
      players.map((_: unknown, index: number): string[] =>
        index === 0 ? ['tick'] : ['hello', 'tick'],
      ),
    )
  })

  test('delivers floods in order both ways', async (): Promise<void> => {
    const handler = new ChatHandler()
    const server = await start(handler)
    const { socket, received } = await join(server.port)
    await until((): boolean => server.connections === 1)

    const body = 'x'.repeat(64 * 1024)
    for (let index = 0; index < 400; index++) {
      server.channels[0]?.writeAndFlush(`${String(index)} ${body}`)
    }

    const writable = server.channels[0]?.isWritable
    for (let index = 0; index < 400; index++) socket.send(body)
    await until(
      (): boolean =>
        received.length === 400 && handler.received === 400 * body.length,
    )

    expect<number[]>(
      received.map((text: string): number => Number.parseInt(text, 10)),
    ).toEqual(received.map((_: string, index: number): number => index))
    expect<boolean | undefined>(writable).toBe(false)
    expect<boolean | undefined>(server.channels[0]?.isWritable).toBe(true)
  })

  test('sends part of a message back', async (): Promise<void> => {
    const server = await start(new CutHandler())
    const socket = new WebSocket(`ws://127.0.0.1:${String(server.port)}`)
    const received: number[][] = []
    socket.binaryType = 'arraybuffer'
    socket.onmessage = (event: MessageEvent<ArrayBuffer>): void => {
      received.push([...new Uint8Array(event.data)])
    }
    socket.onopen = (): void => {
      socket.send(Uint8Array.of(1, 2, 3, 4, 5, 6))
      socket.send(Uint8Array.of(7, 8, 9, 10, 11, 12))
    }
    await until((): boolean => received.length === 4)

    expect<number[][]>(received).toEqual([
      [3, 4],
      [5, 6],
      [9, 10],
      [11, 12],
    ])
  })

  test('closes the players of a dead thread and brings it back', async (): Promise<void> => {
    const threads: RuntimeThread[] = []
    const runtime = Runtime.current
    const spawn = runtime.spawnThread.bind(runtime)
    const spy = spyOn(runtime, 'spawnThread').mockImplementation(
      (options: RuntimeThreadOptions): RuntimeThread => {
        const thread = spawn(options)
        threads.push(thread)
        return thread
      },
    )

    try {
      const logger = new MemoryLogger()
      const server = await start(new ChatHandler(), logger)
      await Promise.all(Array.from({ length: 16 }, () => join(server.port)))
      await until((): boolean => server.connections === 16)

      await threads[0]?.terminate()
      await until((): boolean => server.connections < 16)
      const left = server.connections
      await until((): boolean => threads.length === 3)
      await Bun.sleep(200)
      await Promise.all(Array.from({ length: 16 }, () => join(server.port)))
      await until((): boolean => server.connections === left + 16)

      expect<number>(server.subscriberCount('room')).toBe(left + 16)
      expect<string[]>(
        logger.entries.map((entry: LogEntry): string => entry.message),
      ).toEqual(['WebSocket server failed'])
    } finally {
      spy.mockRestore()
    }
  })

  test('refuses a taken port and frees its own once closed', async (): Promise<void> => {
    const server = await start()
    const { port } = server

    expect<string>(
      (await caught(start(undefined, undefined, port))).message,
    ).toBe('Bind failed')
    await server.close()
    expect<number>((await start(undefined, undefined, port)).port).toBe(port)

    const none = new WebSocketBootstrap()
      .options({ threads: 0 })
      .childHandler((): void => undefined)
    expect<string>((await caught(none.bind({ port: 0 }))).message).toBe(
      'Thread count is invalid',
    )
  })
})
