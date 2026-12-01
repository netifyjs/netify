import { afterEach, describe, expect, test } from 'bun:test'
import { connect as dial } from 'node:net'

import {
  ChannelGroup,
  InboundHandlerAdapter,
  type HandlerContext,
} from '../../src/channel/index.ts'
import {
  BinaryWebSocketFrame,
  PingWebSocketFrame,
  TextWebSocketFrame,
  WebSocketHandshakeComplete,
} from '../../src/codec/index.ts'
import {
  WebSocketBootstrap,
  WebSocketChannel,
  type UpgradeVerdict,
  type WebSocketBootstrapOptions,
  type WebSocketServer,
} from '../../src/serve/index.ts'
import { MemoryLogger, type LogEntry } from '../fixtures/logger/index.ts'
import { caught } from '../fixtures/rejection/index.ts'

const servers: WebSocketServer[] = []

/**
 * Echoes text with a prefix, joins the room and remembers the handshake
 * @class
 */
class RoomHandler extends InboundHandlerAdapter {
  /**
   * Uris from handshake events
   */
  public readonly uris: string[]

  /**
   * Subprotocols from handshake events
   */
  public readonly protocols: (string | null)[]

  /**
   * Data the upgrade hook attached
   */
  public readonly users: unknown[]

  /**
   * Pings that reached the pipeline
   */
  public pings: number

  /**
   * Writability seen on each change
   */
  public readonly writability: boolean[]

  /**
   * Binary frames seen so far
   */
  public readonly frames: BinaryWebSocketFrame[]

  /**
   * Whether to retain binary frames
   */
  public retains: boolean

  /**
   * Starts empty
   */
  public constructor() {
    super()

    this.uris = []
    this.protocols = []
    this.users = []
    this.pings = 0
    this.writability = []
    this.frames = []
    this.retains = false
  }

  /**
   * Notes each writability change
   * @param context gives us the channel
   */
  public override channelWritabilityChanged(context: HandlerContext): void {
    this.writability.push(context.channel.isWritable)
  }

  /**
   * Echoes text and binary frames
   * @param context where replies go
   * @param message a frame
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (message instanceof PingWebSocketFrame) {
      this.pings += 1
    } else if (
      message instanceof TextWebSocketFrame &&
      message.text() === 'flood'
    ) {
      for (let index = 0; index < 50; index++) {
        const bytes = new Uint8Array(65536)
        bytes[0] = index
        context.writeSync(bytes)
      }
    } else if (message instanceof TextWebSocketFrame) {
      context.writeSync(new TextWebSocketFrame(`echo: ${message.text()}`))
    } else if (message instanceof BinaryWebSocketFrame) {
      if (this.retains) message.content.retain()
      this.frames.push(message)
      context.writeSync(message.content)
    }
  }

  /**
   * Joins the room once the handshake is done
   * @param context gives us the channel
   * @param event any user event
   */
  public override userEventTriggered(
    context: HandlerContext,
    event: unknown,
  ): void {
    if (!(event instanceof WebSocketHandshakeComplete)) return

    this.uris.push(event.uri)
    this.protocols.push(event.subprotocol)
    if (context.channel instanceof WebSocketChannel) {
      this.users.push(context.channel.data)
      context.channel.subscribe('room')
    }
  }
}

/**
 * Starts a server with a shared room handler
 * @param handler shared by every channel
 * @param options extra server settings
 * @param logger collects what the server logs
 */
const start = async (
  handler: RoomHandler,
  options: WebSocketBootstrapOptions = {},
  logger: MemoryLogger = new MemoryLogger(),
): Promise<WebSocketServer> => {
  const server = await new WebSocketBootstrap()
    .options({ ...options, path: '/game' })
    .childOptions({ logger })
    .childHandler((channel: WebSocketChannel): void => {
      channel.pipeline.addLast<RoomHandler>('room', handler)
    })
    .bind({ hostname: '127.0.0.1', port: 0 })
  servers.push(server)
  return server
}

/**
 * Opens a client and collects what it receives
 * @param port server port
 */
const connect = async (
  port: number,
): Promise<{ socket: WebSocket; received: (string | ArrayBuffer)[] }> => {
  const socket = new WebSocket(`ws://127.0.0.1:${String(port)}/game?id=1`)
  socket.binaryType = 'arraybuffer'
  const received: (string | ArrayBuffer)[] = []
  socket.onmessage = (event: MessageEvent<string | ArrayBuffer>): void => {
    received.push(event.data)
  }
  await new Promise<void>((resolve: () => void): void => {
    socket.onopen = (): void => {
      resolve()
    }
  })
  return { socket, received }
}

/**
 * A message with its number in the first byte
 * @param index goes in the first byte
 * @param size bytes in the message
 */
const numbered = (index: number, size: number): Uint8Array => {
  const bytes = new Uint8Array(size)

  bytes[0] = index
  return bytes
}

/**
 * First byte of each message, or -1 for an empty one
 * @param received what the client got
 */
const firstBytes = (received: (string | ArrayBuffer)[]): number[] =>
  received.map(
    (data: string | ArrayBuffer): number =>
      new Uint8Array(data as ArrayBuffer)[0] ?? -1,
  )

/**
 * Zero up to one below count
 * @param count how many numbers
 */
const range = (count: number): number[] =>
  Array.from({ length: count }, (_: unknown, index: number): number => index)

/**
 * Waits until the check passes
 * @param check what to wait for
 */
const until = async (check: () => boolean): Promise<void> => {
  const deadline = performance.now() + 3000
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

/**
 * Sends two binary messages and hands back the frames the handler saw
 * @param handler set up how the test wants
 * @param options extra server settings
 */
const twoFrames = async (
  handler: RoomHandler,
  options: WebSocketBootstrapOptions = {},
): Promise<BinaryWebSocketFrame[]> => {
  const server = await start(handler, options)
  const { socket, received } = await connect(server.port)

  socket.send(Uint8Array.of(1))
  await until((): boolean => received.length === 1)
  socket.send(Uint8Array.of(2))
  await until((): boolean => received.length === 2)
  socket.close()
  return handler.frames
}

describe('WebSocketBootstrap', (): void => {
  test('echoes and publishes through the pipeline', async (): Promise<void> => {
    const handler = new RoomHandler()
    const server = await start(handler, { controlFrames: true })
    const first = await connect(server.port)
    const second = await connect(server.port)
    await until((): boolean => server.subscriberCount('room') === 2)

    first.socket.send('hi')
    first.socket.send(Uint8Array.of(1, 2, 3))
    first.socket.ping()
    await until(
      (): boolean => first.received.length === 2 && handler.pings === 1,
    )
    server.publish('room', 'tick')
    await until((): boolean => second.received.length === 1)
    first.socket.close()
    second.socket.close()

    expect<string | ArrayBuffer | undefined>(first.received[0]).toBe('echo: hi')
    expect<number[]>([
      ...new Uint8Array(first.received[1] as ArrayBuffer),
    ]).toEqual([1, 2, 3])
    expect<(string | ArrayBuffer)[]>(second.received).toEqual(['tick'])
    expect<string[]>(handler.uris).toEqual(['/game?id=1', '/game?id=1'])
  })

  test('checks the path, the upgrade hook and the connection limit', async (): Promise<void> => {
    const handler = new RoomHandler()
    const server = await start(handler, {
      upgrade: (request: Request): UpgradeVerdict =>
        request.url.includes('id=1')
          ? { accept: true, data: { user: 'ada' } }
          : { accept: false, status: 401 },
    })
    const base = `http://127.0.0.1:${String(server.port)}`

    const missing = await fetch(`${base}/other`)
    const refused = await fetch(`${base}/game?id=2`, {
      headers: { upgrade: 'websocket', connection: 'upgrade' },
    })
    const { socket } = await connect(server.port)
    await until((): boolean => handler.users.length === 1)
    socket.close()

    expect<number>(missing.status).toBe(404)
    expect<number>(refused.status).toBe(401)
    expect<unknown[]>(handler.users).toEqual([{ user: 'ada' }])

    const limited = new RoomHandler()
    const logger = new MemoryLogger()
    const slow = await start(
      limited,
      {
        maxConnections: 1,
        upgrade: async (request: Request): Promise<UpgradeVerdict> => {
          await Bun.sleep(20)
          if (request.url.includes('id=2')) throw new Error('Hook broke')

          return { accept: true }
        },
      },
      logger,
    )
    const address = `127.0.0.1:${String(slow.port)}/game`

    const broken = await fetch(`http://${address}?id=2`)
    const outcomes = await Promise.all(
      range(4).map(
        (): Promise<string> =>
          new Promise<string>((resolve: (outcome: string) => void): void => {
            const client = new WebSocket(`ws://${address}`, ['alpha', 'beta'])
            client.onopen = (): void => {
              resolve('open')
            }
            client.onerror = (): void => {
              resolve('refused')
            }
          }),
      ),
    )
    await until((): boolean => limited.protocols.length === 1)

    expect<number>(broken.status).toBe(500)
    expect<string[]>(
      logger.entries.map((entry: LogEntry): string => entry.message),
    ).toContain('Upgrade hook failed')
    expect<string[]>(outcomes.toSorted()).toEqual([
      'open',
      'refused',
      'refused',
      'refused',
    ])
    expect<(string | null)[]>(limited.protocols).toEqual(['alpha'])
  })

  test('reuses binary frames nobody kept', async (): Promise<void> => {
    const retaining = new RoomHandler()
    retaining.retains = true

    const pooled = await twoFrames(new RoomHandler())
    const retained = await twoFrames(retaining)
    const fresh = await twoFrames(new RoomHandler(), { pooled: false })

    expect<BinaryWebSocketFrame | undefined>(pooled[1]).toBe(pooled[0])
    expect<BinaryWebSocketFrame | undefined>(retained[1]).not.toBe(retained[0])
    expect<number | undefined>(retained[0]?.content.getUint8(0)).toBe(1)
    expect<BinaryWebSocketFrame | undefined>(fresh[1]).not.toBe(fresh[0])
  })

  test('queues in order instead of dropping when Bun backs up', async (): Promise<void> => {
    const handler = new RoomHandler()
    const server = await start(handler, { backpressureLimit: 1024 })
    const { socket, received } = await connect(server.port)

    socket.send('flood')
    await until((): boolean => received.length === 50)
    socket.close()

    expect<number[]>(firstBytes(received)).toEqual(range(50))
    expect<boolean[]>(handler.writability).toEqual([false, true])

    const lined = await start(new RoomHandler())
    const other = await connect(lined.port)
    await until((): boolean => lined.channels.size === 1)
    const [channel] = [...lined.channels]
    if (channel === undefined) throw new Error('No channel')
    const group = new ChannelGroup().add(channel)

    for (const index of range(50)) channel.writeSync(numbered(index, 65536))
    group.broadcastSync(new Uint8Array(0))
    group.broadcastSync(numbered(200, 1))
    channel.writeEncodedSync(numbered(201, 1))
    await group.broadcast(numbered(202, 1))
    await channel.writeAndFlushEncoded(numbered(203, 1))
    await until((): boolean => other.received.length === 55)
    other.socket.close()

    expect<number[]>(firstBytes(other.received)).toEqual([
      ...range(50),
      -1,
      200,
      201,
      202,
      203,
    ])
  })

  test('keeps publishes in order for a backed up socket', async (): Promise<void> => {
    const server = await start(new RoomHandler(), { backpressureLimit: 1024 })
    const { received } = await connect(server.port)
    await until((): boolean => server.subscriberCount('room') === 1)
    const [channel] = [...server.channels]
    if (channel === undefined) throw new Error('No channel')

    for (const index of range(50)) channel.writeSync(numbered(index, 65536))
    server.publish('room', numbered(100, 1))
    const writable = channel.isWritable
    const subscribers = server.subscriberCount('room')
    channel.writeSync(numbered(101, 1))
    server.publish('room', numbered(102, 1))
    await until((): boolean => received.length === 53)
    server.publish('room', numbered(103, 1))
    await until((): boolean => received.length === 54)

    expect<boolean>(writable).toBe(false)
    expect<number>(subscribers).toBe(1)
    expect<boolean>(channel.isSubscribed('room')).toBe(true)
    expect<number[]>(firstBytes(received)).toEqual([
      ...range(50),
      100,
      101,
      102,
      103,
    ])
  })

  test('sends a turn of writes together, in order and copied', async (): Promise<void> => {
    const server = await start(new RoomHandler())
    const { received } = await connect(server.port)
    await until((): boolean => server.channels.size === 1)
    const [channel] = [...server.channels]
    if (channel === undefined) throw new Error('No channel')
    const scratch = new Uint8Array(4)

    for (const index of range(20)) {
      scratch[0] = index
      channel.writeSync(scratch)
    }

    const held = channel.pendingBytes
    await until((): boolean => received.length === 20)

    expect<number>(held).toBe(80)
    expect<number[]>(firstBytes(received)).toEqual(range(20))
    expect<number>(channel.pendingBytes).toBe(0)

    channel.writeSync(Uint8Array.of(20))
    server.publish('room', Uint8Array.of(21))
    channel.writeSync(Uint8Array.of(22))
    await until((): boolean => received.length === 23)

    expect<number[]>(firstBytes(received).slice(20)).toEqual([20, 21, 22])
  })

  test('sends what is queued before closing and cuts a stalled socket', async (): Promise<void> => {
    const server = await start(new RoomHandler())
    const { socket, received } = await connect(server.port)
    await until((): boolean => server.channels.size === 1)
    const [channel] = [...server.channels]
    if (channel === undefined) throw new Error('No channel')
    let code = 0
    socket.onclose = (event: CloseEvent): void => {
      code = event.code
    }

    for (const index of range(50)) channel.writeSync(numbered(index, 65536))
    const queued = channel.pendingBytes
    await server.close()
    const late = await caught(channel.writeAndFlush(numbered(99, 1)))
    await until((): boolean => code !== 0)

    expect<number>(queued).toBeGreaterThan(0)
    expect<number[]>(firstBytes(received)).toEqual(range(50))
    expect<number>(code).toBe(1000)
    expect<string>(late.message).toBe('Channel is closed')

    const stuck = await start(new RoomHandler(), {
      closeTimeout: 200,
      backpressureLimit: 1024 * 1024,
    })
    const stalled = dial(stuck.port, '127.0.0.1', (): void => {
      stalled.write(
        'GET /game HTTP/1.1\r\nHost: game\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n',
      )
    })
    stalled.once('data', (): void => {
      stalled.pause()
    })
    await until((): boolean => stuck.channels.size === 1)
    const [cut] = [...stuck.channels]
    if (cut === undefined) throw new Error('No channel')

    for (const index of range(200)) cut.writeSync(numbered(index, 65536))
    const stalledBytes = cut.pendingBytes
    const started = performance.now()
    await cut.close()
    await cut.drained
    const took = performance.now() - started
    stalled.destroy()

    expect<number>(stalledBytes).toBeGreaterThan(0)
    expect<number>(took).toBeGreaterThan(150)
    expect<number>(took).toBeLessThan(2000)
  })
})
