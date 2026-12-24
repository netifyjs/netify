import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  test,
} from 'bun:test'

import {
  InboundHandlerAdapter,
  OutboundHandlerAdapter,
  type HandlerContext,
  type InboundHandler,
} from '../../src/channel/index.ts'
import {
  DatagramBootstrap,
  DatagramPacket,
  type DatagramChannel,
} from '../../src/udp/index.ts'
import {
  PacketCipher,
  PacketKind,
  connectPacket,
  disconnectPacket,
  PeerConnected,
  PeerDisconnected,
  type PeerEngine,
  type PeerRegistry,
  readUint32,
  refusalMessage,
  refusePacket,
  ReliableBootstrap,
  ReliableHandler,
  ReliableMessage,
  type ReliableOptions,
  type ReliablePeer,
  Terms,
} from '../../src/reliable/index.ts'
import { MemoryLogger } from '../fixtures/logger/index.ts'
import { caught } from '../fixtures/rejection/index.ts'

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
const channels: DatagramChannel[] = []

/**
 * Keeps every message and event that reaches the end of the pipeline
 * @class
 */
class Inbox extends InboundHandlerAdapter {
  /**
   * Message texts in arrival order
   */
  public readonly texts: string[]

  /**
   * Whole messages in arrival order
   */
  public readonly messages: ReliableMessage[]

  /**
   * User events in arrival order
   */
  public readonly events: unknown[]

  /**
   * Error messages caught
   */
  public readonly errors: string[]

  /**
   * Starts empty
   */
  public constructor() {
    super()

    this.texts = []
    this.messages = []
    this.events = []
    this.errors = []
  }

  /**
   * Records the message
   * @param context unused
   * @param error whatever was thrown
   */
  public override exceptionCaught(
    context: HandlerContext,
    error: unknown,
  ): void {
    this.errors.push(error instanceof Error ? error.message : String(error))
  }

  /**
   * Keeps the message
   * @param context unused
   * @param message should be a ReliableMessage
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!(message instanceof ReliableMessage)) return

    this.messages.push(message)
    this.texts.push(message.content.toString())
  }

  /**
   * Keeps the event
   * @param context unused
   * @param event a peer event
   */
  public override userEventTriggered(
    context: HandlerContext,
    event: unknown,
  ): void {
    this.events.push(event)
  }
}

/**
 * Binds a UDP socket with a reliable handler and an inbox
 * @param options handler settings
 * @param local interface to bind
 */
const open = async (
  options: ReliableOptions,
  local: string = hostname,
): Promise<[DatagramChannel, ReliableHandler, Inbox]> => {
  const handler = new ReliableHandler(options)
  const inbox = new Inbox()
  const channel = await new DatagramBootstrap()
    .options({ logger: new MemoryLogger() })
    .handler((child: DatagramChannel): void => {
      child.pipeline.addLast<ReliableHandler>('reliable', handler)
      child.pipeline.addLast<Inbox>('inbox', inbox)
    })
    .bind({ ...onThreads(), hostname: local })
  channels.push(channel)
  return [channel, handler, inbox]
}

/**
 * Server and connected client sharing the same extra settings
 * @param options settings for both ends
 */
const pair = async (
  options: Omit<ReliableOptions, 'role' | 'server'> = {},
): Promise<{
  readonly server: DatagramChannel
  readonly serverInbox: Inbox
  readonly client: ReliableHandler
  readonly clientInbox: Inbox
}> => {
  const [server, , serverInbox] = await open({ ...options, role: 'server' })
  const [, client, clientInbox] = await open({
    ...options,
    role: 'client',
    server: { hostname, port: server.localAddress.port },
  })
  return { server, serverInbox, client, clientInbox }
}

/**
 * Polls a check, failing after a while
 * @param check what to wait for
 */
const until = async (check: () => boolean): Promise<void> => {
  const deadline = performance.now() + 10_000
  while (!check()) {
    if (performance.now() > deadline) throw new Error('Timed out')
    await Bun.sleep(5)
  }
}

const terms = Terms.of(ReliableHandler.defaultLanes, 1024, 1200, 256 * 1024)

const lossy = { loss: 0.2, latency: 2, jitter: 8, duplicate: 0.05 }

afterEach(async (): Promise<void> => {
  await Promise.all(
    channels
      .splice(0)
      .map((channel: DatagramChannel): Promise<void> => channel.close()),
  )
})

/**
 * What a handler runs its peers with
 * @param handler the handler
 */
const enginesOf = (handler: ReliableHandler): PeerEngine[] => {
  const { registry } = handler as unknown as { registry: PeerRegistry }
  return [...registry.engines]
}

describe.each<number>([0, 2])(
  'ReliableHandler on %i threads',
  (count: number): void => {
    beforeAll((): void => {
      threads = count === 0 ? undefined : count
    })

    afterAll((): void => {
      threads = undefined
    })

    test('delivers in order through loss and keeps large messages whole', async (): Promise<void> => {
      const sent = Array.from(
        { length: 300 },
        (_: unknown, index: number): string => `m${String(index)}`,
      )
      const big = new Uint8Array(100_000).map(
        (_: number, index: number): number => index % 251,
      )

      for (const congestion of [false, true]) {
        const { serverInbox, client, clientInbox } = await pair({
          simulate: lossy,
          congestion,
        })
        const peer = await client.connected

        for (const text of sent) peer.send(0, text)
        peer.send(0, big)
        await until((): boolean => serverInbox.messages.length === 301)
        serverInbox.messages[300]?.reply(serverInbox.messages[300].content)
        await until((): boolean => clientInbox.messages.length === 1)

        expect<string[]>(serverInbox.texts.slice(0, 300)).toEqual(sent)
        expect<Uint8Array | undefined>(
          clientInbox.messages[0]?.content.toUint8Array(),
        ).toEqual(big)
      }

      const plain = await pair()
      const sender = await plain.client.connected

      for (let index = 0; index < 16; index++) {
        sender.send(0, new Uint8Array(200 * 1024).fill(index))
      }

      await until((): boolean => plain.serverInbox.messages.length === 16)

      expect<number[]>(
        plain.serverInbox.messages.map((message: ReliableMessage): number =>
          message.content.getUint8(0),
        ),
      ).toEqual(
        Array.from({ length: 16 }, (_: unknown, index: number) => index),
      )
      expect<number | undefined>(
        plain.serverInbox.messages[15]?.content.readableBytes,
      ).toBe(200 * 1024)
    }, 20_000)

    test('never goes backwards on a sequenced lane', async (): Promise<void> => {
      const { serverInbox, client } = await pair({
        lanes: [{ delivery: 'unreliable-sequenced' }],
        simulate: { jitter: 20 },
      })
      const peer = await client.connected

      for (let index = 0; index < 200; index++) peer.send(0, String(index))
      await Bun.sleep(100)

      const values = serverInbox.texts.map(Number)
      expect<number>(values.length).toBeGreaterThan(0)
      expect<number[]>(values).toEqual(
        [...values].sort((a: number, b: number): number => a - b),
      )
      expect<number>(new Set<number>(values).size).toBe(values.length)
    })

    test('sends what was queued before either side hangs up', async (): Promise<void> => {
      const { server, serverInbox, client, clientInbox } = await pair()
      await client.connected
      await until((): boolean => serverInbox.events.length === 1)
      const joined = serverInbox.events[0]

      if (joined instanceof PeerConnected) joined.peer.send(0, 'closing time')
      await server.close()
      const left = serverInbox.events.at(-1)
      await until((): boolean =>
        clientInbox.events.some(
          (event: unknown): boolean => event instanceof PeerDisconnected,
        ),
      )

      const [other, , otherInbox] = await open({ role: 'server' })
      const [, second] = await open({
        role: 'client',
        server: { hostname, port: other.localAddress.port },
      })
      const leaving = await second.connected
      leaving.send(0, 'last words')
      leaving.close()
      await until((): boolean => otherInbox.events.length === 2)

      const event = clientInbox.events.find(
        (value: unknown): value is PeerDisconnected =>
          value instanceof PeerDisconnected,
      )
      expect<string | undefined>(event?.reason).toBe('closed')
      expect<string | null>(
        left instanceof PeerDisconnected ? left.reason : null,
      ).toBe('local')
      expect<string[]>(clientInbox.texts).toEqual(['closing time'])
      expect<string[]>(otherInbox.texts).toEqual(['last words'])
    })

    test('sends the whole queue once on close and all of it on finish', async (): Promise<void> => {
      const counts: number[] = []
      const reasons: (string | null)[] = []
      const hangUps = [
        (peer: ReliablePeer): void => {
          peer.close()
        },
        (peer: ReliablePeer, channel: DatagramChannel): void => {
          void channel.close()
        },
        (peer: ReliablePeer): void => {
          peer.finish()
        },
      ]
      for (const [index, hangUp] of hangUps.entries()) {
        const { serverInbox, client, clientInbox } = await pair(
          index === 2 ? { simulate: lossy } : {},
        )
        const channel = channels.at(-1)
        if (channel === undefined) throw new Error('Client is missing')

        const peer = await client.connected
        const count = index === 2 ? 500 : 60
        for (let sent = 0; sent < count; sent++) {
          peer.send(0, new Uint8Array(1000))
        }

        hangUp(peer, channel)
        expect<() => void>((): void => {
          peer.send(0, 'late')
        }).toThrow('Peer is closed')
        await until((): boolean => clientInbox.events.length === 2)
        await Bun.sleep(50)
        const left = clientInbox.events[1]
        counts.push(serverInbox.messages.length)
        reasons.push(left instanceof PeerDisconnected ? left.reason : null)
      }

      expect<number[]>(counts).toEqual([60, 60, 500])
      expect<(string | null)[]>(reasons).toEqual(['local', 'local', 'local'])
    })

    test('gives up on finishing once the time is up', async (): Promise<void> => {
      const { server, client, clientInbox } = await pair()
      const peer = await client.connected
      server.pauseReads()
      peer.send(0, 'nobody hears this')
      peer.finish(50)
      await until((): boolean => clientInbox.events.length === 2)
      const left = clientInbox.events[1]

      expect<string | null>(
        left instanceof PeerDisconnected ? left.reason : null,
      ).toBe('timeout')
    })

    test('keeps an encrypted peer through a flood of forged packets', async (): Promise<void> => {
      for (const maxAuthFailures of [0, 20]) {
        const [server, handler, inbox] = await open({
          role: 'server',
          encryption: true,
          maxAuthFailures,
        })
        const [local, client] = await open({
          role: 'client',
          encryption: true,
          server: { hostname, port: server.localAddress.port },
        })
        const peer = await client.connected
        const forged = new Uint8Array(60)
        forged.set(disconnectPacket(peer.session))
        forged[0] = PacketKind.data
        for (let index = 0; index < 500; index++) {
          server.receiveDatagram(
            forged.slice(),
            hostname,
            local.localAddress.port,
          )
        }

        peer.send(0, 'still here')
        if (maxAuthFailures === 0) {
          await until((): boolean => inbox.texts.length === 1)
          expect<number>(handler.snapshot().malformed).toBe(500)
          continue
        }

        await until((): boolean => peer.state === 'closed')
        expect<number>(handler.peers.size).toBe(0)
        expect<string[]>(inbox.errors).toEqual(['Too many forged packets'])
      }
    })

    test('reports a packing fault and tells the other side', async (): Promise<void> => {
      const [server, handler, inbox] = await open({ role: 'server' })
      const [, client] = await open({
        role: 'client',
        server: { hostname, port: server.localAddress.port },
      })
      const peer = await client.connected
      await until((): boolean => handler.peers.size === 1)
      const broken = enginesOf(handler)[0]
      if (broken === undefined) throw new Error('Peer is missing')

      broken.pack = (): void => {
        throw new TypeError('Lane is broken')
      }
      broken.send(0, 'x')
      await until((): boolean => peer.state === 'closed')

      expect<string[]>(inbox.errors).toEqual(['Packet was not built'])
    })

    test('holds to the send rate', async (): Promise<void> => {
      const { serverInbox, client } = await pair({ maxSendRate: 50_000 })
      const peer = await client.connected

      const started = performance.now()
      for (let index = 0; index < 30; index++)
        peer.send(0, new Uint8Array(1000))
      await until((): boolean => serverInbox.messages.length === 30)

      expect<number>(performance.now() - started).toBeGreaterThan(400)
    })

    test('answers a connect with a cookie it takes only once', async (): Promise<void> => {
      const [server, handler] = await open({ role: 'server' })
      const port = server.localAddress.port
      const replies: Uint8Array[] = []
      const socket = await Bun.udpSocket({
        hostname,
        socket: {
          data: (_: unknown, data: Uint8Array): void => {
            replies.push(data)
          },
        },
      })

      socket.send(
        connectPacket(7, 0, null, null, terms),
        server.localAddress.port,
        hostname,
      )
      await until((): boolean => replies.length === 1)
      const challenge = replies[0] ?? new Uint8Array(29)
      const stateless = handler.peers.size
      const answer = connectPacket(
        7,
        readUint32(challenge, 9),
        challenge.slice(13, 29),
        null,
        terms,
      )

      socket.send(answer, port, hostname)
      await until((): boolean => handler.peers.size === 1)
      const session = [...handler.peers][0]?.session ?? 0
      socket.send(disconnectPacket(session), port, hostname)
      await until((): boolean => handler.peers.size === 0)
      replies.length = 0
      socket.send(answer, port, hostname)
      await until((): boolean => replies.length === 1)
      socket.close()

      expect<number | undefined>(challenge[0]).toBe(PacketKind.challenge)
      expect<number>(stateless).toBe(0)
      expect<number | undefined>(replies[0]?.[0]).toBe(PacketKind.challenge)
      expect<number>(handler.peers.size).toBe(0)
    })

    test('agrees limits in the handshake and refuses mismatched lanes', async (): Promise<void> => {
      const [server, handler, serverInbox] = await open({
        role: 'server',
        window: 64,
        maxMessageSize: 64_000,
      })
      const address = { hostname, port: server.localAddress.port }
      const [, client] = await open({ role: 'client', server: address })
      const peer = await client.connected
      const [, stranger] = await open({
        role: 'client',
        server: address,
        lanes: [{ delivery: 'unreliable' }],
      })
      const replies: Uint8Array[] = []
      const socket = await Bun.udpSocket({
        hostname,
        socket: {
          data: (_: unknown, data: Uint8Array): void => {
            replies.push(data)
          },
        },
      })

      const refusal = await caught(stranger.connected)
      socket.send(new Uint8Array(64).fill(1, 0, 1), address.port, hostname)
      socket.send(
        connectPacket(7, 0, null, null, terms).fill(0x4e, 1, 5),
        address.port,
        hostname,
      )
      peer.send(0, new Uint8Array(60_000).fill(9))
      await until((): boolean => serverInbox.messages.length === 1)
      await until((): boolean => handler.snapshot().malformed === 2)
      socket.send(
        connectPacket(7, 0, null, null, terms).fill(1, 5, 6),
        address.port,
        hostname,
      )
      await until((): boolean => replies.length === 1)
      socket.close()

      expect<number[]>([
        peer.snapshot().window,
        [...handler.peers][0]?.snapshot().window ?? 0,
      ]).toEqual([64, 64])
      expect<() => void>((): void => {
        peer.send(0, new Uint8Array(200 * 1024))
      }).toThrow('Message is too large')
      expect<string>(refusal.message).toBe('Lanes do not match')
      expect<string[]>(serverInbox.errors).toEqual([])
      expect<number | undefined>(replies[0]?.[0]).toBe(PacketKind.refuse)
      expect<number[]>([
        handler.snapshot().peers,
        handler.snapshot().handshakesRefused,
      ]).toEqual([1, 2])
    })

    test('tells a client at once why it cannot come in', async (): Promise<void> => {
      const [plain, , plainInbox] = await open({ role: 'server', maxPeers: 1 })
      const [sealed] = await open({ role: 'server', encryption: true })
      const replies: Uint8Array[] = []
      const socket = await Bun.udpSocket({
        hostname,
        socket: {
          data: (
            from: {
              send: (bytes: Uint8Array, port: number, host: string) => void
            },
            data: Uint8Array,
            port: number,
            host: string,
          ): void => {
            replies.push(data)
            if (data[0] !== PacketKind.connect) return
            from.send(refusePacket(readUint32(data, 6), 99), port, host)
          },
        },
      })
      const attempt = async (
        port: number,
        options: Partial<ReliableOptions> = {},
      ): Promise<string> => {
        const [, client] = await open({
          ...options,
          role: 'client',
          server: { hostname, port },
        })
        const outcome = await client.connected.then(
          (): string => 'connected',
          (error: unknown): string => String(error),
        )

        return outcome
      }

      const first = await attempt(plain.localAddress.port)
      const outcomes = [
        await attempt(plain.localAddress.port),
        await attempt(plain.localAddress.port, { encryption: true }),
        await attempt(sealed.localAddress.port),
        await attempt(socket.port),
      ]
      replies.length = 0
      socket.send(
        connectPacket(7, 0, null, new Uint8Array(32), terms),
        sealed.localAddress.port,
        hostname,
      )
      await until((): boolean => replies.length === 1)
      const challenge = replies[0] ?? new Uint8Array(29)
      socket.send(
        connectPacket(
          7,
          readUint32(challenge, 9),
          challenge.slice(13, 29),
          new Uint8Array(32),
          terms,
        ),
        sealed.localAddress.port,
        hostname,
      )
      await until((): boolean => replies.length === 2)
      socket.close()

      expect<string>(first).toBe('connected')
      expect<string[]>(outcomes).toEqual([
        'Error: Server is full',
        'Error: Encryption does not match',
        'Error: Encryption does not match',
        'Error: Connection was refused',
      ])
      expect<string[]>(plainInbox.errors).toEqual([])
      expect<string>(refusalMessage(replies[1]?.[9] ?? 0)).toBe(
        'Key was refused',
      )
    })

    test('caps peers per host and holds back a new salt from a known sender', async (): Promise<void> => {
      const [server, handler] = await open({
        role: 'server',
        maxPeersPerAddress: 2,
      })
      const port = server.localAddress.port
      const attempt = async (local: string): Promise<string> => {
        const [, client] = await open(
          { role: 'client', server: { hostname, port } },
          local,
        )

        return client.connected.then(
          (): string => 'connected',
          (error: unknown): string => String(error),
        )
      }
      const replies: Uint8Array[] = []
      const socket = await Bun.udpSocket({
        hostname: '127.0.0.3',
        socket: {
          data: (_: unknown, data: Uint8Array): void => {
            if (((data[0] ?? 0) & 0x7f) !== PacketKind.data) replies.push(data)
          },
        },
      })
      const join = async (salt: number): Promise<void> => {
        replies.length = 0
        socket.send(connectPacket(salt, 0, null, null, terms), port, hostname)
        await until((): boolean => replies.length === 1)
        const challenge = replies[0] ?? new Uint8Array(29)
        socket.send(
          connectPacket(
            salt,
            readUint32(challenge, 9),
            challenge.slice(13, 29),
            null,
            terms,
          ),
          port,
          hostname,
        )
        await until((): boolean => replies.length === 2)
      }
      const salts = (): number[] =>
        [...handler.peers]
          .filter(
            (peer: ReliablePeer): boolean => peer.address.port === socket.port,
          )
          .map((peer: ReliablePeer): number => peer.salt)

      const outcomes = [
        await attempt(hostname),
        await attempt(hostname),
        await attempt(hostname),
        await attempt('127.0.0.2'),
      ]
      await join(7)
      const refused = handler.snapshot().handshakesRefused
      socket.send(connectPacket(8, 0, null, null, terms), port, hostname)
      await until(
        (): boolean => handler.snapshot().handshakesRefused === refused + 1,
      )
      const early = salts()
      await Bun.sleep(ReliableHandler.resaltAfter)
      await join(8)
      socket.close()

      expect<string[]>(outcomes).toEqual([
        'connected',
        'connected',
        'Error: Server is full',
        'connected',
      ])
      expect<number[]>([...early, ...salts()]).toEqual([7, 8])
    })
  },
)

describe.each<number>([0, 2])(
  'ReliableBootstrap on %i threads',
  (count: number): void => {
    beforeAll((): void => {
      threads = count === 0 ? undefined : count
    })

    afterAll((): void => {
      threads = undefined
    })

    test('encrypts end to end', async (): Promise<void> => {
      const keyPair = ReliableHandler.generateKeyPair()
      const inbox = new Inbox()
      const server = await new ReliableBootstrap()
        .options({ encryption: { keyPair }, simulate: lossy })
        .handler((channel: DatagramChannel): void => {
          channel.pipeline.addLast<Inbox>('inbox', inbox)
        })
        .bind({ ...onThreads(), hostname })
      channels.push(server.channel)
      const client = await new ReliableBootstrap()
        .options({
          encryption: { serverPublicKey: keyPair.publicKey },
          simulate: lossy,
        })
        .connect({ hostname, port: server.channel.localAddress.port })
      channels.push(client.channel)

      for (let index = 0; index < 50; index++) {
        client.peer.send(0, `secret ${String(index)}`)
      }

      await until((): boolean => inbox.texts.length === 50)

      expect<string | undefined>(inbox.texts[49]).toBe('secret 49')
    })

    test('connects by name and over IPv6', async (): Promise<void> => {
      const targets = [
        ['127.0.0.1', 'localhost'],
        ['::1', '::1'],
        ['::1', '0:0:0:0:0:0:0:1'],
        ['127.0.0.1', '::FFFF:127.0.0.1'],
      ] as const

      for (const [local, remote] of targets) {
        const server = await new ReliableBootstrap().bind({
          ...onThreads(),
          hostname: local,
        })
        channels.push(server.channel)
        const client = await new ReliableBootstrap()
          .options({ timeout: 500 })
          .connect({
            hostname: remote,
            port: server.channel.localAddress.port,
          })
        channels.push(client.channel)

        expect<string>(client.peer.state).toBe('connected')
      }

      expect<() => unknown>(
        (): ReliableHandler =>
          new ReliableHandler({
            role: 'client',
            server: { hostname: 'localhost', port: 1 },
          }),
      ).toThrow('Server address is not an IP')
      expect<string>(
        (await caught(new ReliableHandler({ role: 'server' }).connected))
          .message,
      ).toBe('Handler is a server')
    })

    test('fails at once when nothing can be sent or found', async (): Promise<void> => {
      const started = performance.now()
      const unsendable = await caught(
        new ReliableBootstrap()
          .channelOptions({ logger: new MemoryLogger() })
          .connect({ hostname: '255.255.255.255', port: 9 }),
      )
      const unknown = await caught(
        new ReliableBootstrap().connect({
          hostname: 'nobody.invalid',
          port: 9,
        }),
      )

      expect<string[]>([unsendable.message, unknown.message]).toEqual([
        'Connection failed',
        'Connection failed',
      ])
      expect<number>(performance.now() - started).toBeLessThan(5000)
    })

    test('fails to connect to nobody or the wrong key', async (): Promise<void> => {
      const server = await new ReliableBootstrap()
        .options({ encryption: true })
        .bind({ ...onThreads(), hostname })
      channels.push(server.channel)
      const [, nobody, inbox] = await open({
        role: 'client',
        server: { hostname, port: 9 },
        timeout: 150,
      })

      const wrongKey = await caught(
        new ReliableBootstrap()
          .options({
            encryption: {
              serverPublicKey: ReliableHandler.generateKeyPair().publicKey,
            },
          })
          .connect({ hostname, port: server.channel.localAddress.port }),
      )

      expect<string>((await caught(nobody.connected)).message).toBe(
        'Connection timed out',
      )
      expect<string[]>(inbox.errors).toEqual([])
      expect<string>(wrongKey.message).toBe('Connection failed')
      expect<unknown>(wrongKey.cause).toEqual(
        new Error('Server key does not match'),
      )
    })

    test('enforces early admit filter and maxChallengesPerSecond on incoming connects', async (): Promise<void> => {
      const seen: string[] = []
      let allow = false
      const server = await new ReliableBootstrap()
        .options({
          /**
           * Rejects new addresses before issuing cookies
           */
          admit: (address: string): boolean => {
            seen.push(address)
            return allow
          },
          /**
           * Caps outbound stateless challenges
           */
          maxChallengesPerSecond: 1,
        })
        .bind({ ...onThreads(), hostname })
      channels.push(server.channel)

      const replies: Uint8Array[] = []
      const probe = await new DatagramBootstrap()
        .options({
          /**
           * Quiet logger
           */
          logger: new MemoryLogger(),
        })
        .handler((channel: DatagramChannel): void => {
          channel.pipeline.addLast<InboundHandler>('tap', {
            /**
             * Collects challenge packets
             * @param context unused
             * @param message datagram packet
             */
            channelRead: (_context: HandlerContext, message: unknown): void => {
              if (message instanceof DatagramPacket) {
                replies.push(message.content.toUint8Array())
              }
            },
          })
        })
        .bind({ ...onThreads(), hostname, port: 0 })
      channels.push(probe)

      const terms = Terms.of(
        ReliableHandler.defaultLanes,
        1024,
        1200,
        256 * 1024,
      )
      const target = { hostname, port: server.channel.localAddress.port }

      probe.writeAndFlush(
        new DatagramPacket(connectPacket(101, 0, null, null, terms), target),
      )
      await Bun.sleep(30)
      expect<string[]>(seen).toEqual([hostname])
      expect<number>(replies.length).toBe(0)
      expect<number>(server.handler.snapshot().handshakesRefused).toBe(1)

      allow = true
      probe.writeAndFlush(
        new DatagramPacket(connectPacket(102, 0, null, null, terms), target),
      )
      probe.writeAndFlush(
        new DatagramPacket(connectPacket(103, 0, null, null, terms), target),
      )
      probe.writeAndFlush(
        new DatagramPacket(connectPacket(104, 0, null, null, terms), target),
      )
      await Bun.sleep(40)

      expect<number>(replies.length).toBe(1)
      expect<number | undefined>(replies[0]?.[0]).toBe(PacketKind.challenge)
      expect<number>(server.handler.snapshot().handshakesRefused).toBe(3)
    })

    test('batches challenge flushes in read bursts and isolates peer cipher exhaustion', async (): Promise<void> => {
      let flushes = 0
      const handler = new ReliableHandler({ role: 'server' })
      const server = await new DatagramBootstrap()
        .options({ logger: new MemoryLogger() })
        .handler((child: DatagramChannel): void => {
          child.pipeline.addLast<OutboundHandlerAdapter>(
            'probe',
            new (class extends OutboundHandlerAdapter {
              /**
               * Counts flushes emitted downstream
               * @param context pipeline slot
               */
              public override flush(context: HandlerContext): void {
                flushes += 1
                context.flush()
              }
            })(),
          )
          child.pipeline.addLast<ReliableHandler>('reliable', handler)
        })
        .bind({ ...onThreads(), hostname })
      channels.push(server)

      const replies: Uint8Array[] = []
      const clientSocket = await Bun.udpSocket({
        hostname,
        socket: {
          data: (_: unknown, data: Uint8Array): void => {
            replies.push(data.slice())
          },
        },
      })
      const port = server.localAddress.port
      const salts = Array.from(
        { length: 32 },
        (_: unknown, index: number): number => 1001 + index,
      )
      for (const salt of salts) {
        clientSocket.send(
          connectPacket(salt, 0, null, null, terms),
          port,
          hostname,
        )
      }

      await until((): boolean => replies.length === salts.length)
      clientSocket.close()

      expect<number[]>(
        replies.map((packet: Uint8Array): number => readUint32(packet, 5)),
      ).toEqual(salts)
      expect<number>(flushes).toBeLessThan(salts.length)

      const [encrypted, encryptedHandler, serverInbox] = await open({
        role: 'server',
        encryption: true,
      })
      const serverAddress = { hostname, port: encrypted.localAddress.port }
      const [, firstClient] = await open({
        role: 'client',
        server: serverAddress,
        encryption: true,
      })
      const [, secondClient, secondInbox] = await open({
        role: 'client',
        server: serverAddress,
        encryption: true,
      })
      await Promise.all([firstClient.connected, secondClient.connected])
      await until((): boolean => encryptedHandler.peers.size === 2)

      const [exhaustedPeer, healthyPeer] = enginesOf(encryptedHandler)
      if (exhaustedPeer?.cipher === null || exhaustedPeer === undefined) {
        throw new Error('Peer cipher is missing')
      }

      if (healthyPeer === undefined) throw new Error('Second peer is missing')
      ;(exhaustedPeer.cipher as unknown as { counter: number }).counter =
        PacketCipher.maxCounter

      exhaustedPeer.send(0, 'overflow')
      healthyPeer.send(0, 'still-alive')
      await until((): boolean => secondInbox.texts.includes('still-alive'))
      await until((): boolean => encryptedHandler.peers.size === 1)

      const disconnected = serverInbox.events.find(
        (event: unknown): event is PeerDisconnected =>
          event instanceof PeerDisconnected &&
          event.peer === exhaustedPeer.peer,
      )
      expect<string | undefined>(disconnected?.reason).toBe('local')
      expect<string[]>(serverInbox.errors).toEqual([
        'Packet was not built',
        'Disconnect was not sent',
      ])
      expect<string[]>(secondInbox.texts).toEqual(['still-alive'])
    })
  },
)
