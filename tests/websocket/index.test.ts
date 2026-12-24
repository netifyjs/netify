import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  test,
} from 'bun:test'
import { connect as dial } from 'node:net'
import { connect as dialTls } from 'node:tls'

import {
  ChannelGroup,
  InboundHandlerAdapter,
  ShutdownEvent,
  type ChannelOptions,
  type HandlerContext,
  type InboundHandler,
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
  WebSocketServer,
  WebSocketTopics,
  type UpgradeVerdict,
  type WebSocketBootstrapOptions,
  type WebSocketState,
} from '../../src/websocket/index.ts'
import {
  Runtime,
  type RuntimeTlsOptions,
  type RuntimeWebSocketServer,
} from '../../src/runtime/index.ts'
import { createCertificate } from '../fixtures/certificate/index.ts'
import { MemoryLogger, type LogEntry } from '../fixtures/logger/index.ts'
import { caught } from '../fixtures/rejection/index.ts'
import { refusal } from '../fixtures/upgrade/index.ts'

const servers: WebSocketServer[] = []

/**
 * Threads the servers under test use, or undefined
 */
let threads: number | undefined

/**
 * Settings that put a server on the threads under test
 */
const onThreads = (): WebSocketBootstrapOptions =>
  threads === undefined ? {} : { threads }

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
   * Whether to pause reads on the first message and never resume
   */
  public stalls: boolean

  /**
   * Whether to close on a shutdown event
   */
  public leaves: boolean

  /**
   * Text of messages that reached the pipeline
   */
  public readonly texts: string[]

  /**
   * Errors that reached the pipeline
   */
  public readonly errors: unknown[]

  /**
   * Shutdown events seen
   */
  public shutdowns: number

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
    this.stalls = false
    this.leaves = false
    this.texts = []
    this.errors = []
    this.shutdowns = 0
  }

  /**
   * Keeps the error
   * @param _context not used
   * @param error what went wrong
   */
  public override exceptionCaught(
    _context: HandlerContext,
    error: unknown,
  ): void {
    this.errors.push(error)
  }

  /**
   * Notes each writability change
   * @param context holds the channel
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
    if (this.stalls && !context.channel.isReadPaused) {
      context.channel.pauseReads()
    }

    if (message instanceof PingWebSocketFrame) {
      this.pings += 1
    } else if (
      message instanceof TextWebSocketFrame &&
      message.text() === 'flood'
    ) {
      for (const index of range(50)) context.write(numbered(index, LARGE))
      context.flush()
    } else if (message instanceof TextWebSocketFrame) {
      this.texts.push(message.text())
      context.writeAndFlush(new TextWebSocketFrame(`echo: ${message.text()}`))
    } else if (message instanceof BinaryWebSocketFrame) {
      if (this.retains) message.content.retain()
      this.frames.push(message)
      context.writeAndFlush(message.content)
    }
  }

  /**
   * Joins the room once the handshake is done
   * @param context holds the channel
   * @param event any user event
   */
  public override userEventTriggered(
    context: HandlerContext,
    event: unknown,
  ): void {
    if (event instanceof ShutdownEvent) {
      this.shutdowns += 1
      if (this.leaves) void context.close()
      return
    }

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
 * @param child extra channel settings
 */
const start = async (
  handler: RoomHandler,
  options: WebSocketBootstrapOptions = {},
  logger: MemoryLogger = new MemoryLogger(),
  child: ChannelOptions = {},
): Promise<WebSocketServer> => {
  const server = await new WebSocketBootstrap()
    .options({ ...onThreads(), ...options, path: '/game' })
    .childOptions({ ...child, logger })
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
 * Opens a TLS WebSocket client and collects what it receives
 * @param port server port
 * @param ca PEM certificate authority to trust
 */
const connectSecure = async (
  port: number,
  ca: string,
): Promise<{ socket: WebSocket; received: (string | ArrayBuffer)[] }> => {
  const socket = new WebSocket(`wss://127.0.0.1:${String(port)}/game?id=1`, {
    /**
     * Trust the test certificate
     */
    tls: {
      /**
       * Self-signed certificate authority
       */
      ca,
      /**
       * Matching subject name
       */
      serverName: 'localhost',
    },
  })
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
 * SHA-256 fingerprint of the certificate presented on a TLS port
 * @param port listening TLS port
 */
const peerFingerprint = (port: number): Promise<string> =>
  new Promise<string>(
    (
      resolve: (fingerprint: string) => void,
      reject: (error: Error) => void,
    ): void => {
      const socket = dialTls(
        {
          /**
           * Local loopback host
           */
          host: '127.0.0.1',
          /**
           * Target TLS port
           */
          port,
          /**
           * SNI server name
           */
          servername: 'localhost',
          /**
           * Inspect self-signed test certs directly
           */
          rejectUnauthorized: false,
        },
        (): void => {
          const fingerprint = socket.getPeerCertificate().fingerprint256
          socket.end()
          resolve(fingerprint)
        },
      )
      socket.once('error', (error: Error): void => {
        reject(error)
      })
    },
  )

/**
 * Enough that fifty of them fill any socket
 */
const LARGE = 256 * 1024

/**
 * Lets a channel queue all fifty
 */
const ROOMY: ChannelOptions = { maxPendingBytes: 32 * 1024 * 1024 }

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
 * Waits for the check to pass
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

describe.each<number>([0, 2])(
  'WebSocketBootstrap on %d threads',
  (count: number): void => {
    beforeAll((): void => {
      threads = count === 0 ? undefined : count
    })

    afterAll((): void => {
      threads = undefined
    })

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

      expect<string | ArrayBuffer | undefined>(first.received[0]).toBe(
        'echo: hi',
      )
      expect<number[]>([
        ...new Uint8Array(first.received[1] as ArrayBuffer),
      ]).toEqual([1, 2, 3])
      expect<(string | ArrayBuffer)[]>(second.received).toEqual(['tick'])
      expect<string[]>(handler.uris).toEqual(['/game?id=1', '/game?id=1'])
    })

    test('knows who was connected after they left', async (): Promise<void> => {
      const server = await start(new RoomHandler())
      const { socket } = await connect(server.port)
      await until((): boolean => server.connections === 1)
      const [channel] = server.channels
      socket.close()
      await channel?.closed

      expect(channel?.remoteAddress).toMatch(/127\.0\.0\.1|::1/)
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
      const refused = await refusal(`${base}/game?id=2`)
      const { socket } = await connect(server.port)
      await until((): boolean => handler.users.length === 1)
      socket.close()

      expect<number>(missing.status).toBe(404)
      expect<number>(refused).toBe(401)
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
            if (request.url.includes('id=3')) {
              return { accept: true, headers: { 'bad name': 'x' } }
            }

            return { accept: true }
          },
        },
        logger,
      )
      const address = `127.0.0.1:${String(slow.port)}/game`

      const broken = await fetch(`http://${address}?id=2`)
      const unusable = await refusal(`http://${address}?id=3`)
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
      expect<number>(unusable).toBe(500)
      expect<string[]>(
        logger.entries.map((entry: LogEntry): string => entry.message),
      ).toEqual(['Upgrade hook failed', 'Upgrade failed'])
      expect<string[]>(outcomes.toSorted()).toEqual([
        'open',
        'refused',
        'refused',
        'refused',
      ])
      expect<(string | null)[]>(limited.protocols).toEqual(['alpha'])

      const perAddress = await start(new RoomHandler(), {
        maxConnectionsPerAddress: 1,
      })
      const held = await connect(perAddress.port)
      const turnedAway = await refusal(
        `http://127.0.0.1:${String(perAddress.port)}/game`,
      )
      held.socket.close()
      await until((): boolean => perAddress.connections === 0)
      await Bun.sleep(20)
      const again = await connect(perAddress.port)
      again.socket.close()

      expect<number>(turnedAway).toBe(429)
    })

    test('reuses binary frames nobody kept', async (): Promise<void> => {
      const retaining = new RoomHandler()
      retaining.retains = true

      const pooled = await twoFrames(new RoomHandler())
      const retained = await twoFrames(retaining)
      const fresh = await twoFrames(new RoomHandler(), { pooled: false })

      expect<BinaryWebSocketFrame | undefined>(pooled[1]).toBe(pooled[0])
      expect<BinaryWebSocketFrame | undefined>(retained[1]).not.toBe(
        retained[0],
      )
      expect<number | undefined>(retained[0]?.content.getUint8(0)).toBe(1)
      expect<BinaryWebSocketFrame | undefined>(fresh[1]).not.toBe(fresh[0])
    })

    test('queues in order instead of dropping when Bun backs up', async (): Promise<void> => {
      const handler = new RoomHandler()
      const limits = { backpressureLimit: 1024 }
      const server = await start(handler, limits, new MemoryLogger(), ROOMY)
      const { socket, received } = await connect(server.port)

      socket.send('flood')
      await until((): boolean => received.length === 50)
      socket.close()

      expect<number[]>(firstBytes(received)).toEqual(range(50))
      expect<boolean[]>(handler.writability).toEqual([false, true])

      const lined = await start(
        new RoomHandler(),
        {},
        new MemoryLogger(),
        ROOMY,
      )
      const other = await connect(lined.port)
      await until((): boolean => lined.connections === 1)
      const [channel] = lined.channels
      if (channel === undefined) throw new Error('No channel')
      const group = new ChannelGroup().add(channel)

      for (const index of range(50)) channel.write(numbered(index, LARGE))
      channel.flush()
      group.broadcast(new Uint8Array(0))
      group.broadcast(numbered(200, 1))
      channel.send(numbered(201, 1))
      await until((): boolean => other.received.length === 53)
      other.socket.close()

      expect<number[]>(firstBytes(other.received)).toEqual([
        ...range(50),
        -1,
        200,
        201,
      ])
    })

    test('keeps publishes in order for a backed up socket', async (): Promise<void> => {
      const limits: WebSocketBootstrapOptions[] = [
        { backpressureLimit: 1024 },
        { parkLimit: 1024 },
      ]

      for (const options of limits) {
        const server = await start(
          new RoomHandler(),
          options,
          new MemoryLogger(),
          ROOMY,
        )
        const { received } = await connect(server.port)
        await until((): boolean => server.subscriberCount('room') === 1)
        const [channel] = server.channels
        if (channel === undefined) throw new Error('No channel')

        for (const index of range(50)) channel.write(numbered(index, LARGE))
        channel.flush()
        server.publish('room', numbered(100, 1))
        const writable = channel.isWritable
        const subscribers = server.subscriberCount('room')
        channel.writeAndFlush(numbered(101, 1))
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
      }
    })

    test('sends flushed writes before a publish and never copies them', async (): Promise<void> => {
      const server = await start(new RoomHandler())
      const { received } = await connect(server.port)
      await until((): boolean => server.subscriberCount('room') === 1)
      const [channel] = server.channels
      if (channel === undefined) throw new Error('No channel')

      for (const index of range(20)) channel.writeAndFlush(Uint8Array.of(index))
      const held = channel.pendingBytes
      server.publish('room', Uint8Array.of(20))
      channel.writeAndFlush(Uint8Array.of(21))
      await until((): boolean => received.length === 22)

      expect<number>(held).toBe(threads === undefined ? 20 : 0)
      expect<number[]>(firstBytes(received)).toEqual(range(22))
      expect<number>(channel.pendingBytes).toBe(0)
    })

    test('holds publishes for the flush delay, in order with writes, joins and leaves', async (): Promise<void> => {
      const server = await start(new RoomHandler(), {}, new MemoryLogger(), {
        flushDelay: 40,
      })
      const first = await connect(server.port)
      const second = await connect(server.port)
      await until((): boolean => server.subscriberCount('room') === 2)
      const [one, two] = server.channels
      if (one === undefined || two === undefined) throw new Error('No channel')

      const bytes = Uint8Array.of(1)
      server.publish('room', bytes)
      bytes[0] = 9
      one.publish('room', Uint8Array.of(2))
      two.unsubscribe('room')
      one.writeAndFlush(Uint8Array.of(3))
      server.publish('room', Uint8Array.of(4))
      two.subscribe('room')
      const subscribers = server.subscriberCount('room')
      server.publish('room', Uint8Array.of(5))
      await Bun.sleep(10)
      const early = first.received.length + second.received.length
      await until((): boolean => first.received.length === 4)
      await until((): boolean => second.received.length === 3)

      expect<number>(early).toBe(0)
      expect<number>(subscribers).toBe(2)
      expect<number[]>(firstBytes(first.received)).toEqual([1, 3, 4, 5])
      expect<number[]>(firstBytes(second.received)).toEqual([1, 2, 5])
    })

    test('sends held publishes before a close', async (): Promise<void> => {
      const server = await start(new RoomHandler(), {}, new MemoryLogger(), {
        flushDelay: 1000,
      })
      const { received } = await connect(server.port)
      await until((): boolean => server.subscriberCount('room') === 1)

      server.publish('room', Uint8Array.of(1))
      await server.channels[0]?.close()
      await until((): boolean => received.length === 1)

      expect<number[]>(firstBytes(received)).toEqual([1])
    })

    test('pauses the socket while reads are paused', async (): Promise<void> => {
      const handler = new RoomHandler()
      handler.stalls = true
      const server = await start(handler, {}, new MemoryLogger(), {
        maxBacklogBytes: 1024 * 1024,
        maxPendingBytes: 64 * 1024 * 1024,
      })
      const { socket } = await connect(server.port)
      await until((): boolean => server.connections === 1)
      const [channel] = server.channels
      if (channel === undefined) throw new Error('No channel')

      for (const index of range(400))
        socket.send(`${String(index)}${'x'.repeat(16384)}`)
      await Bun.sleep(200)
      const during = handler.texts.length
      const active = channel.isActive
      handler.stalls = false
      channel.resumeReads()
      await until((): boolean => handler.texts.length === 400)
      socket.close()

      expect<number>(during).toBe(1)
      expect<boolean>(active).toBe(true)
      expect<string[]>(
        handler.texts.map((text: string): string => text.replaceAll('x', '')),
      ).toEqual(range(400).map(String))
    })

    test('sends what is queued before closing and cuts a stalled socket', async (): Promise<void> => {
      const server = await start(
        new RoomHandler(),
        {},
        new MemoryLogger(),
        ROOMY,
      )
      const { socket, received } = await connect(server.port)
      await until((): boolean => server.connections === 1)
      const [channel] = server.channels
      if (channel === undefined) throw new Error('No channel')
      let code = 0
      socket.onclose = (event: CloseEvent): void => {
        code = event.code
      }

      for (const index of range(50)) channel.write(numbered(index, LARGE))
      channel.flush()
      const queued = channel.pendingBytes
      await server.close()
      channel.writeAndFlush(numbered(99, 1))
      await until((): boolean => code !== 0)

      expect<number>(queued).toBeGreaterThan(0)
      expect<number[]>(firstBytes(received)).toEqual(range(50))
      expect<number>(code).toBe(1000)

      const stuck = await start(
        new RoomHandler(),
        { backpressureLimit: 1024 * 1024 },
        new MemoryLogger(),
        { closeTimeout: 200, maxPendingBytes: 32 * 1024 * 1024 },
      )
      const stalled = dial(stuck.port, '127.0.0.1', (): void => {
        stalled.write(
          'GET /game HTTP/1.1\r\nHost: game\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n',
        )
      })
      stalled.once('data', (): void => {
        stalled.pause()
      })
      await until((): boolean => stuck.connections === 1)
      const [cut] = stuck.channels
      if (cut === undefined) throw new Error('No channel')

      for (const index of range(200)) cut.write(numbered(index, 65536))
      cut.flush()
      const stalledBytes = cut.pendingBytes
      const started = performance.now()
      await cut.close()
      const took = performance.now() - started
      stalled.destroy()

      expect<number>(stalledBytes).toBeGreaterThan(0)
      expect<number>(took).toBeGreaterThan(150)
      expect<number>(took).toBeLessThan(2000)
    })

    test('closes with 1011 once a queue overflows', async (): Promise<void> => {
      const handler = new RoomHandler()
      const server = await start(handler, {}, new MemoryLogger(), {
        maxPendingBytes: 1000,
        maxBacklogBytes: 1000,
      })
      const codes: number[] = []
      const opened = async (): Promise<WebSocket> => {
        const { socket } = await connect(server.port)
        socket.onclose = (event: CloseEvent): void => {
          codes.push(event.code)
        }

        return socket
      }

      await opened()
      await until((): boolean => server.connections === 1)
      server.channels[0]?.writeAndFlush(new Uint8Array(2000))
      await until((): boolean => codes.length === 1)

      const reader = await opened()
      await until((): boolean => server.connections === 1)
      server.channels[0]?.pauseReads()
      reader.send(new Uint8Array(2000))
      await until((): boolean => codes.length === 2)

      expect<number[]>(codes).toEqual([1011, 1011])
      expect<string[]>(handler.errors.map(String)).toEqual([
        'QueueFullError: Write queue is full',
        'Error: Read backlog is full',
      ])
    })

    test('tells channels about a graceful shutdown and closes the rest at the deadline', async (): Promise<void> => {
      const leaving = new RoomHandler()
      leaving.leaves = true
      const staying = new RoomHandler()
      const polite = await start(leaving)
      const stubborn = await start(staying)
      await connect(polite.port)
      await connect(stubborn.port)
      await until(
        (): boolean => polite.connections === 1 && stubborn.connections === 1,
      )

      const started = performance.now()
      await polite.shutdownGracefully(5000)
      const quick = performance.now() - started
      await stubborn.shutdownGracefully(100)

      expect<number>(quick).toBeLessThan(1000)
      expect<number[]>([leaving.shutdowns, staying.shutdowns]).toEqual([1, 1])
      expect<number[]>([polite.connections, stubborn.connections]).toEqual([
        0, 0,
      ])
      expect<boolean>(polite.isOpen).toBe(false)
    })

    test('reloads TLS certificates without dropping active WebSockets', async (): Promise<void> => {
      const firstCert = await createCertificate()
      const secondCert = await createCertificate()

      for (const reusePort of [true, false]) {
        const server = await start(new RoomHandler(), {
          tls: firstCert,
          reusePort,
        })
        const before = await peerFingerprint(server.port)
        const first = await connectSecure(server.port, firstCert.cert)
        await until((): boolean => server.subscriberCount('room') === 1)

        await server.reloadTls(secondCert)
        const after = await peerFingerprint(server.port)
        expect<string>(after).not.toBe(before)

        first.socket.send('alive')
        await until((): boolean => first.received.length === 1)
        expect<string | ArrayBuffer | undefined>(first.received[0]).toBe(
          'echo: alive',
        )

        const second = await connectSecure(server.port, secondCert.cert)
        await until((): boolean => server.subscriberCount('room') === 2)
        server.publish('room', 'tick')
        await until(
          (): boolean =>
            first.received.length === 2 && second.received.length === 1,
        )
        expect<string | ArrayBuffer | undefined>(first.received[1]).toBe('tick')
        expect<string | ArrayBuffer | undefined>(second.received[0]).toBe(
          'tick',
        )

        const [firstChannel, secondChannel] = server.channels
        if (firstChannel === undefined || secondChannel === undefined) {
          throw new Error('Missing channels')
        }

        firstChannel.publish('room', 'from-old')
        secondChannel.publish('room', 'from-new')
        await until(
          (): boolean =>
            first.received.length === 3 && second.received.length === 2,
        )
        expect<string | ArrayBuffer | undefined>(second.received[1]).toBe(
          'from-old',
        )
        expect<string | ArrayBuffer | undefined>(first.received[2]).toBe(
          'from-new',
        )

        const bad = await caught(
          server.reloadTls({ key: 'invalid', cert: 'invalid' }),
        )
        expect<string>(bad.message).toBe('TLS reload failed')
        expect<string>(await peerFingerprint(server.port)).toBe(after)

        first.socket.close()
        second.socket.close()
      }

      const plain = await start(new RoomHandler())
      expect<string>((await caught(plain.reloadTls(firstCert))).message).toBe(
        'TLS is not enabled',
      )

      const closed = await start(new RoomHandler(), { tls: firstCert })
      await closed.close()
      expect<string>((await caught(closed.reloadTls(secondCert))).message).toBe(
        'Server is closed',
      )
    }, 10000)

    test('rejects pending async upgrades with 503 after drain stops accepting', async (): Promise<void> => {
      const release = Promise.withResolvers<UpgradeVerdict>()
      const entered = Promise.withResolvers<undefined>()
      const server = await start(new RoomHandler(), {
        /**
         * Pauses the upgrade mid-flight
         */
        upgrade: async (): Promise<UpgradeVerdict> => {
          entered.resolve(undefined)
          return release.promise
        },
      })

      const request = refusal(`http://127.0.0.1:${String(server.port)}/game`)
      await entered.promise

      const draining = server.drain({
        /**
         * Short drain wait
         */
        timeout: 200,
      })
      release.resolve({
        /**
         * Accepts after the server already stopped
         */
        accept: true,
      })

      const response = await request
      await draining

      expect<number>(response).toBe(503)
      expect<number>(server.connections).toBe(0)
    })

    test('retains text frames across await and preserves negative publish results', async (): Promise<void> => {
      const kept: TextWebSocketFrame[] = []
      const delayed: string[] = []
      const server = await new WebSocketBootstrap()
        .options({ ...onThreads(), path: '/game' })
        .childHandler((channel: WebSocketChannel): void => {
          channel.pipeline.addLast<InboundHandler>('text', {
            /**
             * Retains each text frame before awaiting
             * @param context pipeline slot
             * @param message incoming frame
             */
            channelRead: async (
              context: HandlerContext,
              message: unknown,
            ): Promise<void> => {
              if (!(message instanceof TextWebSocketFrame)) return

              message.content.retain()
              kept.push(message)
              await Bun.sleep(15)
              delayed.push(message.text())
              message.content.release()
              context.writeAndFlush(new TextWebSocketFrame(message.text()))
            },
          })
        })
        .bind({ hostname: '127.0.0.1', port: 0 })
      servers.push(server)

      const client = await connect(server.port)
      client.socket.send('alpha')
      client.socket.send('beta')
      await until((): boolean => client.received.length === 2)
      client.socket.close()

      expect<string[]>(delayed).toEqual(['alpha', 'beta'])
      expect<TextWebSocketFrame | undefined>(kept[0]).not.toBe(kept[1])
      expect<string[]>(
        kept.map((frame: TextWebSocketFrame): string => frame.text()),
      ).toEqual(['alpha', 'beta'])
      expect<number[]>([
        WebSocketTopics.combine(10, 20),
        WebSocketTopics.combine(10, -1),
        WebSocketTopics.combine(-1, 10),
        WebSocketTopics.combine(-1, -1),
        WebSocketTopics.combine(0, 12),
      ]).toEqual([30, -1, -1, -1, 12])
    })

    test('cleans up a retired server if stop rejects without unhandled rejections', async (): Promise<void> => {
      const unhandled: unknown[] = []
      const onUnhandled = (reason: unknown): void => {
        unhandled.push(reason)
      }
      process.on('unhandledRejection', onUnhandled)

      let firstPublishes = 0
      let secondPublishes = 0
      const first = {
        /**
         * Bound host
         */
        hostname: '127.0.0.1',
        /**
         * Bound port
         */
        port: 1234,
        /**
         * Rejects to test retire cleanup
         */
        stop: (): Promise<void> => Promise.reject(new Error('Stop failed')),
        /**
         * Counts publishes reaching the retired server
         */
        publish: (): number => {
          firstPublishes += 1
          return 1
        },
        /**
         * Reports one active subscriber
         */
        subscriberCount: (): number => 1,
      } as unknown as RuntimeWebSocketServer<WebSocketState>
      const second = {
        /**
         * Bound host
         */
        hostname: '127.0.0.1',
        /**
         * Bound port
         */
        port: 1234,
        /**
         * Resolves cleanly on shutdown
         */
        stop: (): Promise<void> => Promise.resolve(),
        /**
         * Counts publishes reaching the active server
         */
        publish: (): number => {
          secondPublishes += 1
          return 1
        },
        /**
         * Reports two active subscribers
         */
        subscriberCount: (): number => 2,
      } as unknown as RuntimeWebSocketServer<WebSocketState>

      try {
        const topics = new WebSocketTopics(1024, (): void => undefined)
        const server = new WebSocketServer(
          first,
          new Set<WebSocketChannel>(),
          topics,
          {
            /**
             * Returns the replacement server on reload
             */
            restart: (): RuntimeWebSocketServer<WebSocketState> => second,
            /**
             * Allows overlap during reload
             */
            reusePort: true,
          },
        )

        await server.reloadTls({
          /**
           * Dummy certificate for reload
           */
          cert: 'cert',
          /**
           * Dummy private key for reload
           */
          key: 'key',
        })
        await Bun.sleep(20)

        expect<number>(server.subscriberCount('room')).toBe(2)
        server.publish('room', 'hello')
        expect<number>(firstPublishes).toBe(0)
        expect<number>(secondPublishes).toBe(1)
        expect<unknown[]>(unhandled).toEqual([])

        await server.close()
      } finally {
        process.off('unhandledRejection', onUnhandled)
      }
    })

    test('rolls back a failed reload and stops it on a closed server', async (): Promise<void> => {
      const stopped: string[] = []
      const running = (name: string): RuntimeWebSocketServer<WebSocketState> =>
        ({
          /**
           * Notes who stopped
           */
          stop: (): void => {
            stopped.push(name)
          },
        }) as unknown as RuntimeWebSocketServer<WebSocketState>
      const before = {
        /**
         * Certificate in use
         */
        cert: 'before',
        /**
         * Key in use
         */
        key: 'before',
      }
      const restarts: unknown[] = []
      let closing = false
      const server: WebSocketServer = new WebSocketServer(
        running('first'),
        new Set<WebSocketChannel>(),
        new WebSocketTopics(1024, (): void => undefined),
        {
          /**
           * Fails on any certificate except the first
           * @param tls certificates to serve
           */
          restart: async (
            tls: RuntimeTlsOptions,
          ): Promise<RuntimeWebSocketServer<WebSocketState>> => {
            restarts.push(tls)
            if (tls !== before) throw new Error('Server is closed')
            if (!closing) return running('rollback')

            await server.close()
            return running('late')
          },
          /**
           * Certificates in use
           */
          tls: before,
        },
      )
      const next = {
        /**
         * Replacement certificate
         */
        cert: 'after',
        /**
         * Replacement key
         */
        key: 'after',
      }

      const failed = await caught(server.reloadTls(next))
      expect<string>(failed.message).toBe('TLS reload failed')
      expect<unknown[]>(restarts).toEqual([next, before])
      expect<string[]>(stopped).toEqual(['first'])

      closing = true
      const late = await caught(server.reloadTls(next))
      expect<string>(late.message).toBe('Server is closed')
      expect<string | undefined>(stopped.at(-1)).toBe('late')
    })
  },
)

describe('WebSocketBootstrap', (): void => {
  test('warns that compression is off on Node', async (): Promise<void> => {
    const logger = new MemoryLogger()
    Runtime.use(Runtime.node())
    try {
      await start(new RoomHandler(), { perMessageDeflate: true }, logger)
    } finally {
      Runtime.reset()
    }

    expect<string[]>(
      logger.entries.map((entry: LogEntry): string => entry.message),
    ).toEqual(['Compression is not supported on Node'])
  })
})
