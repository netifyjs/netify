import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  test,
} from 'bun:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { connect as dialTls } from 'node:tls'

import {
  Bootstrap,
  Dispatcher,
  FirstReadHandler,
  SecureDispatcher,
  ServerBootstrap,
  type BindOptions,
  type ClientOptions,
  type ConnectOptions,
  type ServerChannel,
  type ServerOptions,
  type SocketData,
} from '../../src/tcp/index.ts'
import { Admission } from '../../src/admission/index.ts'
import {
  ShutdownEvent,
  type Channel,
  type HandlerContext,
  type InboundHandler,
} from '../../src/channel/index.ts'
import {
  NodeRuntime,
  Runtime,
  type RuntimeListener,
  type RuntimeListenOptions,
  type RuntimeSocket,
} from '../../src/runtime/index.ts'
import { createCertificate } from '../fixtures/certificate/index.ts'
import { Collector } from '../fixtures/collector/index.ts'
import { EchoHandler } from '../fixtures/handlers/index.ts'
import { MemoryLogger, type LogEntry } from '../fixtures/logger/index.ts'
import { caught } from '../fixtures/rejection/index.ts'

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
      .options({ ...onThreads(), ...options })
      .childHandler((channel: Channel): void => {
        channel.pipeline.addLast<EchoHandler>('echo', new EchoHandler())
      }),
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
  client.channel.writeAndFlush(new TextEncoder().encode(text))
  return client.collector.text(text.length)
}

/**
 * Some bytes that aren't all the same
 * @param size how many
 */
const pattern = (size: number): Uint8Array =>
  new Uint8Array(size).map((_: number, index: number): number => index % 251)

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
          host: hostname,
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

describe.each<number>([0, 2])(
  'Bootstrap on %i threads',
  (count: number): void => {
    beforeAll((): void => {
      threads = count === 0 ? undefined : count
    })

    afterAll((): void => {
      threads = undefined
    })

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

    test('tracks children and closes them with the server', async (): Promise<void> => {
      const accepted = new Collector()
      const server = await bind(
        new ServerBootstrap()
          .options(onThreads())
          .childHandler((channel: Channel): void => {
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
    })

    test('delivers a large write under backpressure', async (): Promise<void> => {
      const payload = pattern(8 * 1024 * 1024)
      const chunk = 64 * 1024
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
               * Floods the client in chunks, waiting whenever it backs up
               */
              channelActive: async (): Promise<void> => {
                for (let offset = 0; offset < payload.length; offset += chunk) {
                  if (!channel.isWritable) await channel.writable()
                  channel.writeAndFlush(
                    payload.subarray(offset, offset + chunk),
                  )
                }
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

      expect<number>(Buffer.compare(received, payload)).toBe(0)
      expect<boolean[]>(writable.slice(0, 2)).toEqual([false, true])
    })

    test('keeps order behind a slow handler', async (): Promise<void> => {
      const payload = pattern(2 * 1024 * 1024)
      const received = new Collector()
      const server = await bind(
        new ServerBootstrap()
          .options(onThreads())
          .childHandler((channel: Channel): void => {
            channel.pipeline
              .addLast<InboundHandler>('slow', {
                /**
                 * Holds reads back while it sits on each chunk
                 * @param context where to pass it
                 * @param message chunk that came in
                 */
                channelRead: async (
                  context: HandlerContext,
                  message: unknown,
                ): Promise<void> => {
                  context.channel.pauseReads()
                  await Bun.sleep(1)
                  context.fireChannelRead(message)
                  context.channel.resumeReads()
                },
              })
              .addLast<Collector>('collector', received)
          }),
      )
      const { channel } = await connect({ hostname, port: server.port })

      channel.writeAndFlush(payload)
      const bytes = await received.waitFor(payload.length)

      expect<number>(Buffer.compare(bytes, payload)).toBe(0)
    })

    test('turns away extra connections and closes quiet ones', async (): Promise<void> => {
      const server = await bind(
        new ServerBootstrap()
          .options({ ...onThreads(), maxConnectionsPerAddress: 1 })
          .childOptions({ idleTimeout: 1000, logger: new MemoryLogger() })
          .childHandler((): void => {
            return
          }),
      )
      const first = await connect({ hostname, port: server.port })
      while (server.connections === 0) await Bun.sleep(1)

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
      expect<string[]>(
        [
          '2001:db8:1:2:aaaa::1',
          '2001:0db8:0001:0002:ffff:0:0:9',
          '2001:db8:1:3::1',
          '::ffff:10.0.0.1',
          '::ffff:0a00:0001',
          '0:0:0:0:0:ffff:10.0.0.1',
          '10.0.0.1',
        ].map((address: string): string => Admission.groupOf(address)),
      ).toEqual([
        '2001:db8:1:2::/64',
        '2001:db8:1:2::/64',
        '2001:db8:1:3::/64',
        '10.0.0.1',
        '10.0.0.1',
        '10.0.0.1',
        '10.0.0.1',
      ])
    }, 5000)

    test('hangs up on silent peers and stalled TLS handshakes', async (): Promise<void> => {
      const certificate = await createCertificate()
      const names: string[][] = []
      const quiet = await bind(
        new ServerBootstrap()
          .childOptions({ firstReadTimeout: 100, logger: new MemoryLogger() })
          .childHandler((channel: Channel): void => {
            channel.pipeline.addLast<EchoHandler>('echo', new EchoHandler())
            void channel.closed.then((): void => {
              names.push(channel.pipeline.names())
            })
          }),
      )
      const secure = await echoServer({
        tls: certificate,
        handshakeTimeout: 100,
      })
      const silent = await connect({ hostname, port: quiet.port })
      const chatty = await connect({ hostname, port: quiet.port })
      const stalled = Promise.withResolvers<undefined>()
      await Bun.connect({
        hostname,
        port: secure.port,
        socket: {
          /**
           * Never starts the handshake
           */
          data: (): void => undefined,
          /**
           * The server gave up on it
           */
          close: (): void => {
            stalled.resolve(undefined)
          },
        },
      })

      const echoed = await roundTrip(chatty, 'hi')
      await Promise.all([silent.channel.closed, stalled.promise])
      await Bun.sleep(150)
      const open = chatty.channel.isActive
      await chatty.channel.close()
      while (names.length < 2) await Bun.sleep(1)

      expect<string>(echoed).toBe('hi')
      expect<boolean>(open).toBe(true)
      expect<string[][]>(names).toEqual([
        [FirstReadHandler.handlerName, 'echo'],
        ['echo'],
      ])
    }, 5000)

    test('logs a TLS handshake that failed', async (): Promise<void> => {
      const logger = new MemoryLogger()
      const server = await bind(
        new ServerBootstrap()
          .options({ ...onThreads(), tls: await createCertificate() })
          .childOptions({ logger })
          .childHandler((): void => undefined),
      )
      const socket = await Bun.connect({
        hostname,
        port: server.port,
        socket: { data: (): void => undefined },
      })
      socket.write('not a client hello\r\n\r\n')
      while (logger.entries.length === 0) await Bun.sleep(1)

      expect<string | undefined>(logger.entries[0]?.message).toBe(
        'Connection failed',
      )
    }, 5000)

    test('filters sockets before channel allocation without leaking slots', async (): Promise<void> => {
      let allow = false
      let allocations = 0
      const server = await bind(
        new ServerBootstrap()
          .options({
            ...onThreads(),
            /**
             * Only one connection allowed
             */
            maxConnections: 1,
            /**
             * Controlled by the allow flag
             */
            admit: (): boolean => allow,
          })
          .childHandler((channel: Channel): void => {
            allocations += 1
            channel.pipeline.addLast<EchoHandler>('echo', new EchoHandler())
          }),
      )

      await connect({ hostname, port: server.port }).then(
        (client: Client): Promise<void> => client.channel.closed,
        (): void => undefined,
      )
      expect<number>(allocations).toBe(0)
      expect<number>(server.connections).toBe(0)

      allow = true
      const admitted = await connect({ hostname, port: server.port })
      expect<string>(await roundTrip(admitted, 'ok')).toBe('ok')
      expect<number>(allocations).toBe(1)
    })

    test('supports connectTimeout, AbortSignal and ServerChannel.drain', async (): Promise<void> => {
      const preAborted = new AbortController()
      preAborted.abort(new Error('cancelled'))
      const bootstrap = new Bootstrap()
        .options({
          /**
           * Quiet logger
           */
          logger: new MemoryLogger(),
        })
        .handler((): void => {
          return
        })

      const abortedError = await caught(
        bootstrap.connect(
          { hostname, port: 1 },
          {
            /**
             * Already aborted signal
             */
            signal: preAborted.signal,
          },
        ),
      )
      expect<string>(abortedError.message).toBe('Connect aborted')

      const timedBootstrap = new Bootstrap()
        .options({
          /**
           * Short connect timeout
           */
          connectTimeout: 50,
          /**
           * Quiet logger
           */
          logger: new MemoryLogger(),
        })
        .handler((): void => {
          return
        })

      const unroutable = await timedBootstrap
        .connect({ hostname: '192.0.2.1', port: 65000 })
        .then(
          (): string => 'connected',
          (error: unknown): string =>
            error instanceof Error ? error.message : String(error),
        )
      expect<boolean>(
        unroutable === 'Connect timed out' ||
          unroutable === 'Connection failed',
      ).toBe(true)

      const shutdownEvents: ShutdownEvent[] = []
      const server = await bind(
        new ServerBootstrap()
          .options(onThreads())
          .childHandler((channel: Channel): void => {
            channel.pipeline.addLast<InboundHandler>('graceful', {
              /**
               * Records shutdown events and closes cleanly
               * @param context pipeline slot
               * @param event user event
               */
              userEventTriggered: (
                context: HandlerContext,
                event: unknown,
              ): void => {
                if (event instanceof ShutdownEvent) {
                  shutdownEvents.push(event)
                  setTimeout((): void => {
                    void context.close()
                  }, 20)
                }
              },
            })
          }),
      )
      const client = await connect({ hostname, port: server.port })
      while (server.connections < 1) await Bun.sleep(1)

      expect<boolean>(server.isOpen).toBe(true)
      expect<boolean>(server.isDraining).toBe(false)

      const draining = server.drain({
        /**
         * Plenty of time for the 20 ms handler close
         */
        timeout: 1000,
      })

      expect<boolean>(server.isOpen).toBe(false)
      expect<boolean>(server.isDraining).toBe(true)

      await draining

      expect<number>(shutdownEvents.length).toBe(1)
      expect<boolean>(server.isOpen).toBe(false)
      expect<boolean>(server.isDraining).toBe(false)
      expect<number>(server.connections).toBe(0)
      await client.collector.inactive

      const sticky = await bind(
        new ServerBootstrap().options(onThreads()).childHandler((): void => {
          return
        }),
      )
      const linger = await connect({ hostname, port: sticky.port })
      while (sticky.connections < 1) await Bun.sleep(1)

      const drainAbort = new AbortController()
      setTimeout((): void => {
        drainAbort.abort()
      }, 25)
      const startedAt = performance.now()
      await sticky.drain({
        /**
         * Long timeout cut short by signal
         */
        timeout: 5000,
        /**
         * Cancels wait early
         */
        signal: drainAbort.signal,
      })

      expect<number>(performance.now() - startedAt).toBeLessThan(1000)
      expect<number>(sticky.connections).toBe(0)
      await linger.collector.inactive
    }, 5000)

    test('reloads TLS certificates without dropping active connections', async (): Promise<void> => {
      const firstCert = await createCertificate()
      const secondCert = await createCertificate()

      for (const reusePort of [true, false]) {
        const server = await echoServer({ tls: firstCert, reusePort })
        const before = await peerFingerprint(server.port)
        const existing = await connect(
          { hostname, port: server.port },
          { tls: { ca: firstCert.cert, serverName: 'localhost' } },
        )
        expect<string>(await roundTrip(existing, 'before')).toBe('before')

        await server.reloadTls(secondCert)
        const after = await peerFingerprint(server.port)
        expect<string>(after).not.toBe(before)
        expect<string>(await roundTrip(existing, 'still-open')).toBe(
          'still-open',
        )

        const fresh = await connect(
          { hostname, port: server.port },
          { tls: { ca: secondCert.cert, serverName: 'localhost' } },
        )
        expect<string>(await roundTrip(fresh, 'after')).toBe('after')

        const bad = await caught(
          server.reloadTls({ key: 'invalid', cert: 'invalid' }),
        )
        expect<string>(bad.message).toBe('TLS reload failed')
        expect<string>(await peerFingerprint(server.port)).toBe(after)
      }

      const plain = await echoServer()
      expect<string>((await caught(plain.reloadTls(firstCert))).message).toBe(
        'TLS is not enabled',
      )

      const closed = await echoServer({ tls: firstCert })
      await closed.close()
      expect<string>((await caught(closed.reloadTls(secondCert))).message).toBe(
        'Server is closed',
      )

      const concurrent = await echoServer({ tls: firstCert, reusePort: false })
      await Promise.all([
        concurrent.reloadTls(secondCert),
        concurrent.reloadTls(firstCert),
      ])
      expect<string>(await peerFingerprint(concurrent.port)).toBe(
        await (async (): Promise<string> => {
          const check = await echoServer({ tls: firstCert })
          return peerFingerprint(check.port)
        })(),
      )

      const interrupting = await bind(
        new ServerBootstrap().options(onThreads()).childHandler((): void => {
          return
        }),
      )
      const held = await connect({ hostname, port: interrupting.port })
      while (interrupting.connections < 1) await Bun.sleep(1)

      const started = performance.now()
      const draining = interrupting.drain({
        /**
         * Long timeout interrupted by close()
         */
        timeout: 15_000,
      })
      await Bun.sleep(20)
      await interrupting.close()
      await draining

      expect<number>(performance.now() - started).toBeLessThan(1500)
      expect<number>(interrupting.connections).toBe(0)
      await held.collector.inactive
    }, 10000)

    test('validates server options, rolls back failed admission setup and gates TLS activation on handshake', async (): Promise<void> => {
      const invalidOptions: ServerOptions[] = [
        { maxConnections: 0 },
        { maxConnections: -1 },
        { maxConnections: Number.NaN },
        { maxConnections: 1.5 },
        { maxConnectionsPerAddress: 0 },
        { maxConnectionsPerAddress: -2 },
        { maxConnectionsPerAddress: Number.POSITIVE_INFINITY },
        { handshakeTimeout: -1 },
        { handshakeTimeout: Number.NaN },
        { handshakeTimeout: 10.5 },
      ]
      for (const option of invalidOptions) {
        expect<() => ServerBootstrap>((): ServerBootstrap =>
          new ServerBootstrap().options(option),
        ).toThrow(RangeError)
      }

      const certificate = await createCertificate()
      const untimedTls = await echoServer({
        tls: certificate,
        handshakeTimeout: 0,
      })
      const untimedClient = await connect(
        { hostname, port: untimedTls.port },
        { tls: { ca: certificate.cert, serverName: 'localhost' } },
      )
      expect<string>(await roundTrip(untimedClient, 'zero-timeout')).toBe(
        'zero-timeout',
      )

      const released: string[] = []
      const failures: string[] = []
      let terminated = false
      const dispatcher = new Dispatcher(
        (): void => {
          return
        },
        {},
        {
          /**
           * Admits the socket
           */
          admit: (): boolean => true,
          /**
           * Records released addresses
           * @param address remote IP
           */
          release: (address: string): void => {
            released.push(address)
          },
          /**
           * Unused for failing setup
           */
          opened: (): void => {
            return
          },
          /**
           * Records setup failures
           * @param error why setup failed
           */
          failed: (error: Error): void => {
            failures.push(error.message)
          },
        },
      )
      const brokenSocket = {
        remoteAddress: '10.0.0.5',
        remotePort: 1234,
        data: undefined as SocketData,
        setNoDelay: (): void => {
          throw new Error('NoDelay failed')
        },
        terminate: (): void => {
          terminated = true
        },
      } as unknown as RuntimeSocket<SocketData>

      dispatcher.handler().open?.(brokenSocket)
      expect<string[]>(released).toEqual(['10.0.0.5'])
      expect<boolean>(terminated).toBe(true)
      expect<SocketData>(brokenSocket.data).toBeUndefined()
      expect<string[]>(failures).toEqual(['NoDelay failed'])

      let secureActivations = 0
      const secureReleased: string[] = []
      const secureFailures: string[] = []
      let secureTerminated = false
      const secureDispatcher = new SecureDispatcher(
        (channel: Channel): void => {
          channel.pipeline.addLast<InboundHandler>('probe', {
            /**
             * Counts activations
             */
            channelActive: (): void => {
              secureActivations += 1
            },
          })
        },
        { firstReadTimeout: 50 },
        {
          /**
           * Admits the TLS socket
           */
          admit: (): boolean => true,
          /**
           * Tracks slot release
           * @param address remote IP
           */
          release: (address: string): void => {
            secureReleased.push(address)
          },
          /**
           * Unused for rejected handshake
           */
          opened: (): void => {
            return
          },
          /**
           * Tracks handshake errors
           * @param error authorization failure
           */
          failed: (error: Error): void => {
            secureFailures.push(error.message)
          },
        },
        500,
      )
      const tlsSocket = {
        remoteAddress: '10.0.0.6',
        remotePort: 443,
        data: undefined as SocketData,
        setNoDelay: (): void => undefined,
        end: (): void => undefined,
        terminate: (): void => {
          secureTerminated = true
        },
      } as unknown as RuntimeSocket<SocketData>
      const secureHandler = secureDispatcher.handler()
      secureHandler.open?.(tlsSocket)
      expect<number>(secureActivations).toBe(0)
      expect<boolean>(tlsSocket.data?.isActive ?? false).toBe(false)

      secureHandler.handshake?.(tlsSocket, false, new Error('Bad client cert'))
      await Bun.sleep(0)
      expect<number>(secureActivations).toBe(0)
      expect<boolean>(secureTerminated).toBe(true)
      expect<string[]>(secureReleased).toEqual(['10.0.0.6'])
      expect<string[]>(secureFailures).toEqual(['Bad client cert'])

      let liveActivations = 0
      const gated = await bind(
        new ServerBootstrap()
          .options({ ...onThreads(), tls: certificate, handshakeTimeout: 120 })
          .childOptions({ firstReadTimeout: 40, logger: new MemoryLogger() })
          .childHandler((channel: Channel): void => {
            channel.pipeline.addLast<InboundHandler>('gate', {
              /**
               * Counts activations after TLS completes
               */
              channelActive: (): void => {
                liveActivations += 1
              },
            })
          }),
      )
      const closed = Promise.withResolvers<undefined>()
      await Bun.connect({
        hostname,
        port: gated.port,
        socket: {
          /**
           * Never starts TLS
           */
          data: (): void => undefined,
          /**
           * Handshake clock terminated the socket
           */
          close: (): void => {
            closed.resolve(undefined)
          },
        },
      })
      await closed.promise
      expect<number>(liveActivations).toBe(0)
    })
  },
)

describe('ServerBootstrap', (): void => {
  test('logs faults a listener has after the bind', async (): Promise<void> => {
    const reports: ((error: Error) => void)[] = []

    /**
     * Keeps hold of what listeners report to
     * @class
     */
    class FaultyRuntime extends NodeRuntime {
      /**
       * Notes the callback and listens as usual
       * @param options where to listen
       */
      public override listen<T>(
        options: RuntimeListenOptions<T>,
      ): Promise<RuntimeListener> {
        if (options.onError !== undefined) reports.push(options.onError)
        return super.listen<T>(options)
      }
    }

    const logger = new MemoryLogger()
    const fault = new Error('Too many open files')
    Runtime.use(new FaultyRuntime())
    try {
      const server = await new ServerBootstrap()
        .childOptions({ logger })
        .childHandler((): void => undefined)
        .bind({ port: 0 })
      for (const report of reports) report(fault)
      await server.close()
    } finally {
      Runtime.reset()
    }

    expect<LogEntry[]>(logger.entries).toEqual([
      { level: 'warn', fields: { err: fault }, message: 'Listener failed' },
    ])
  })
})
