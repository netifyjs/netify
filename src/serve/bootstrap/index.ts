import { ByteBuf } from '../../buffer/index.ts'
import { ServerChannel } from '../../bootstrap/listener/index.ts'
import type { ChannelOptions } from '../../channel/index.ts'
import type { ChannelSetup } from '../../channel/setup/index.ts'
import { HttpHeaders } from '../../codec/http/headers/index.ts'
import { PingWebSocketFrame } from '../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../codec/websocket/frame/pong/index.ts'
import { WebSocketHandshakeComplete } from '../../codec/websocket/handshake/index.ts'
import { ConsoleLogger } from '../../logger/index.ts'
import { Runtime } from '../../runtime/index.ts'
import type {
  RuntimeTlsOptions,
  RuntimeWebSocket,
  RuntimeWebSocketServer,
} from '../../runtime/types/index.ts'
import { WebSocketChannel } from '../channel/index.ts'
import { UpgradeGate, type UpgradeHandler } from '../gate/index.ts'
import { WebSocketOutbound } from '../outbound/index.ts'
import { WebSocketTopics } from '../topics/index.ts'
import type { WebSocketState } from '../transport/index.ts'

/**
 * Where to listen
 */
export type WebSocketBindOptions = {
  /**
   * Interface to bind, or all of them
   */
  readonly hostname?: string

  /**
   * Use 0 to let the OS pick a free port
   */
  readonly port: number
}

/**
 * How the native server behaves, the limits keep a bad client from hurting it
 */
export type WebSocketBootstrapOptions = {
  /**
   * Path that upgrades, or any
   */
  readonly path?: string

  /**
   * Certificates for wss
   */
  readonly tls?: RuntimeTlsOptions

  /**
   * Lets several processes share the port
   */
  readonly reusePort?: boolean

  /**
   * Open connections allowed at once, extras get a 503
   */
  readonly maxConnections?: number

  /**
   * Open connections allowed from one IP, extras get a 429
   */
  readonly maxConnectionsPerAddress?: number

  /**
   * Biggest message a client may send, 1 MiB by default
   */
  readonly maxPayloadLength?: number

  /**
   * Seconds of silence before an idle socket closes, 120 by default
   */
  readonly idleTimeout?: number

  /**
   * Bytes queued per socket before messages drop, 16 MiB by default
   */
  readonly backpressureLimit?: number

  /**
   * Bytes held for a socket before topics queue here, 1 MiB by default
   */
  readonly parkLimit?: number

  /**
   * Close a socket that goes past backpressureLimit, off by default
   */
  readonly closeOnBackpressureLimit?: boolean

  /**
   * Compress messages with permessage-deflate, off by default
   */
  readonly perMessageDeflate?: boolean

  /**
   * Ping idle sockets so dead ones get noticed, on by default
   */
  readonly sendPings?: boolean

  /**
   * Checks each request before the upgrade
   */
  readonly upgrade?: UpgradeHandler

  /**
   * Pass pings and pongs to the pipeline as frames, off by default
   */
  readonly controlFrames?: boolean

  /**
   * Reuses each channel's binary frame once channelRead returns, true by default
   */
  readonly pooled?: boolean
}

/**
 * Extra hooks for WebSocketServer
 */
export type WebSocketReloadOptions = {
  /**
   * Starts a replacement server with updated TLS settings
   */
  readonly restart?: (
    tls: RuntimeTlsOptions,
  ) =>
    | RuntimeWebSocketServer<WebSocketState>
    | Promise<RuntimeWebSocketServer<WebSocketState>>

  /**
   * Active TLS settings used for rollback on failure
   */
  readonly tls?: RuntimeTlsOptions

  /**
   * Whether several listeners can bind the port together
   */
  readonly reusePort?: boolean

  /**
   * Invoked as the server stops accepting new upgrades
   */
  readonly onStop?: () => void
}

/**
 * Server shape whose stop call may return a promise
 */
type StoppableServer = {
  /**
   * Stops accepting requests
   * @param closeActiveConnections drop open sockets as well
   */
  stop(closeActiveConnections?: boolean): unknown
}

/**
 * A running WebSocket server
 * @class
 */
export class WebSocketServer extends ServerChannel {
  /**
   * Runtime WebSocket server underneath
   */
  private server: RuntimeWebSocketServer<WebSocketState>

  /**
   * Every open channel
   */
  private readonly sockets: ReadonlySet<WebSocketChannel>

  /**
   * Looks after topics for backed up channels
   */
  private readonly topics: WebSocketTopics

  /**
   * Earlier servers still draining open sockets after a TLS reload
   */
  private readonly retired: Set<RuntimeWebSocketServer<WebSocketState>>

  /**
   * Starts a replacement server with new TLS settings, or null
   */
  private readonly restart:
    | ((
        tls: RuntimeTlsOptions,
      ) =>
        | RuntimeWebSocketServer<WebSocketState>
        | Promise<RuntimeWebSocketServer<WebSocketState>>)
    | null

  /**
   * Active TLS settings used for rollback on failure, or null
   */
  private currentTls: RuntimeTlsOptions | null

  /**
   * Whether several listeners can bind the port together
   */
  private readonly reusePort: boolean

  /**
   * Hook called as the server stops accepting upgrades, or null
   */
  private readonly onStop: (() => void) | null

  /**
   * Wraps the runtime WebSocket server
   * @param server runtime WebSocket server
   * @param children shared with the bootstrap
   * @param topics shared with every channel
   * @param options optional hooks such as TLS reload
   */
  public constructor(
    server: RuntimeWebSocketServer<WebSocketState>,
    children: ReadonlySet<WebSocketChannel>,
    topics: WebSocketTopics,
    options: WebSocketReloadOptions = {},
  ) {
    super(
      { hostname: server.hostname, port: server.port },
      children,
      (): void => {
        server.stop(false)
      },
    )

    this.server = server
    this.sockets = children
    this.topics = topics
    this.retired = new Set<RuntimeWebSocketServer<WebSocketState>>()
    this.restart = options.restart ?? null
    this.currentTls = options.tls ?? null
    this.reusePort = options.reusePort ?? false
    this.onStop = options.onStop ?? null
    this.topics.addServer(server)
  }

  /**
   * Every open channel
   */
  public override get channels(): readonly WebSocketChannel[] {
    return [...this.sockets]
  }

  /**
   * Whether TLS reload is configured on this WebSocket server
   */
  protected override canReloadTls(): boolean {
    return this.server.reloadTls !== undefined || this.restart !== null
  }

  /**
   * Swaps TLS certificates for new connections while open sockets stay alive
   * @param tls replacement certificates and TLS settings
   */
  protected override async performReloadTls(
    tls: RuntimeTlsOptions,
  ): Promise<void> {
    if (this.server.reloadTls !== undefined) {
      try {
        this.server.reloadTls(tls)
        this.currentTls = tls
      } catch (cause) {
        throw new Error('TLS reload failed', { cause })
      }

      return
    }

    const restart = this.restart
    if (restart === null) throw new Error('TLS is not enabled')

    if (this.reusePort) {
      let next: RuntimeWebSocketServer<WebSocketState>
      try {
        next = await restart(tls)
      } catch (cause) {
        throw new Error('TLS reload failed', { cause })
      }

      if (!this.isOpen) {
        next.stop(false)
        throw new Error('Server is closed')
      }

      const previous = this.server
      this.server = next
      this.currentTls = tls
      this.topics.addServer(next)
      this.retire(previous)
      return
    }

    const previous = this.server
    const previousTls = this.currentTls
    this.retire(previous)

    try {
      const next = await restart(tls)
      if (!this.isOpen) {
        next.stop(false)
        throw new Error('Server is closed')
      }

      this.server = next
      this.currentTls = tls
      this.topics.addServer(next)
    } catch (cause) {
      if (cause instanceof Error && cause.message === 'Server is closed') {
        throw cause
      }

      if (this.isOpen && previousTls !== null) {
        try {
          const rollback = await restart(previousTls)
          this.server = rollback
          this.topics.addServer(rollback)
        } catch (rollbackCause) {
          throw new Error('TLS reload rollback failed', {
            cause: rollbackCause,
          })
        }
      }

      throw new Error('TLS reload failed', { cause })
    }
  }

  /**
   * Sends to everyone on a topic, encoded once and fanned out natively
   * @param topic the topic
   * @param content bytes go as binary, strings as text
   */
  public publish(
    topic: string,
    content: ByteBuf | Uint8Array | string,
  ): number {
    const message =
      content instanceof ByteBuf ? content.toUint8Array() : content

    let sent = this.topics.publish(this.server, topic, message, null)
    for (const stale of this.retired) {
      sent = WebSocketTopics.combine(
        sent,
        this.topics.publishExtra(stale, topic, message),
      )
    }

    return sent
  }

  /**
   * How many sockets are on a topic
   * @param topic the topic
   */
  public subscriberCount(topic: string): number {
    let count = this.server.subscriberCount(topic) + this.topics.count(topic)
    for (const stale of this.retired) {
      count += stale.subscriberCount(topic)
    }

    return count
  }

  /**
   * Stops accepting new connections on the active and retired servers
   */
  protected override stopAccepting(): void {
    this.onStop?.()
    WebSocketServer.stopQuietly(this.server)
    for (const stale of this.retired) {
      WebSocketServer.stopQuietly(stale)
    }
  }

  /**
   * Stops accepting on an earlier server and forgets it once its sockets drain
   * @param previous server replaced by a reload
   */
  private retire(previous: RuntimeWebSocketServer<WebSocketState>): void {
    this.retired.add(previous)
    const cleanup = (): void => {
      this.retired.delete(previous)
      this.topics.removeServer(previous)
    }

    const stopping = WebSocketServer.stopServer(previous)
    if (stopping !== null) {
      void stopping.then(cleanup, cleanup)
      return
    }

    const waitForOwned = (): void => {
      const owned: Promise<void>[] = []
      for (const channel of this.sockets) {
        if (channel.belongsTo(previous)) owned.push(channel.closed)
      }

      if (owned.length === 0) {
        cleanup()
        return
      }

      void Promise.all(owned).then(waitForOwned, cleanup)
    }

    waitForOwned()
  }

  /**
   * Stops a server and swallows any rejected stop promise
   * @param target server to stop
   */
  private static stopQuietly(
    target: RuntimeWebSocketServer<WebSocketState>,
  ): void {
    const stopping = WebSocketServer.stopServer(target)
    if (stopping !== null) {
      void stopping.catch((): undefined => undefined)
    }
  }

  /**
   * Stops a server and returns its stop promise if one was returned, or null
   * @param target server to stop
   */
  private static stopServer(
    target: RuntimeWebSocketServer<WebSocketState>,
  ): Promise<unknown> | null {
    const server: StoppableServer = target
    const result = server.stop(false)
    return result instanceof Promise ? result : null
  }
}

/**
 * Builder for WebSocket servers where each accepted socket gets a channel
 * @class
 */
export class WebSocketBootstrap {
  /**
   * Biggest message by default
   */
  public static readonly defaultMaxPayloadLength = 1024 * 1024

  /**
   * Bytes queued per socket by default
   */
  public static readonly defaultBackpressureLimit = 16 * 1024 * 1024

  /**
   * Bytes held for a socket by default before its topics are parked
   */
  public static readonly defaultParkLimit = 1024 * 1024

  /**
   * Pipeline setup, or null
   */
  private initializer: ChannelSetup<WebSocketChannel> | null

  /**
   * Settings for the server
   */
  private serverSettings: WebSocketBootstrapOptions

  /**
   * Settings every channel gets
   */
  private childSettings: ChannelOptions

  /**
   * Starts with no handler and default settings
   */
  public constructor() {
    this.initializer = null
    this.serverSettings = {}
    this.childSettings = {}
  }

  /**
   * Builds each channel's pipeline
   * @param setup adds the handlers
   */
  public childHandler(setup: ChannelSetup<WebSocketChannel>): this {
    this.initializer = setup
    return this
  }

  /**
   * Settings for the server, like the path, TLS and limits
   * @param options replaces anything set before
   */
  public options(options: WebSocketBootstrapOptions): this {
    this.serverSettings = options
    return this
  }

  /**
   * Settings every channel gets, like the logger
   * @param options replaces anything set before
   */
  public childOptions(options: ChannelOptions): this {
    this.childSettings = options
    return this
  }

  /**
   * Starts listening
   * @param address host and port
   */
  public async bind(address: WebSocketBindOptions): Promise<WebSocketServer> {
    const initializer = this.initializer
    if (initializer === null) throw new Error('Handler is not set')

    const settings = this.serverSettings
    const childSettings = this.childSettings
    const logger = childSettings.logger ?? new ConsoleLogger()
    const gate = new UpgradeGate({
      /**
       * Upgrade path, or null
       */
      path: settings.path ?? null,
      /**
       * Connection cap
       */
      maxConnections: settings.maxConnections ?? Number.POSITIVE_INFINITY,
      /**
       * Connection cap per IP
       */
      maxConnectionsPerAddress:
        settings.maxConnectionsPerAddress ?? Number.POSITIVE_INFINITY,
      /**
       * Upgrade hook, or null
       */
      upgrade: settings.upgrade ?? null,
      /**
       * Same logger the channels get
       */
      logger,
    })
    const ceiling =
      settings.backpressureLimit ?? WebSocketBootstrap.defaultBackpressureLimit
    const children = new Set<WebSocketChannel>()
    const topics = new WebSocketTopics(
      Math.min(
        settings.parkLimit ?? WebSocketBootstrap.defaultParkLimit,
        ceiling,
      ),
      WebSocketOutbound.settle,
      ceiling,
    )
    let server: RuntimeWebSocketServer<WebSocketState>
    try {
      server = await this.serve(
        address,
        initializer,
        children,
        topics,
        gate,
        settings,
        settings.tls,
      )
    } catch (cause) {
      throw new Error('Bind failed', { cause })
    }

    const onStop = (): void => {
      gate.stop()
    }
    if (settings.tls === undefined) {
      return new WebSocketServer(server, children, topics, {
        /**
         * Stops pending upgrades as the server shuts down
         */
        onStop,
      })
    }

    const bound: WebSocketBindOptions = {
      /**
       * Resolved interface
       */
      hostname: server.hostname,
      /**
       * Resolved port
       */
      port: server.port,
    }
    return new WebSocketServer(server, children, topics, {
      /**
       * Starts a replacement server on the bound address
       * @param tls replacement certificates
       */
      restart: (
        tls: RuntimeTlsOptions,
      ): Promise<RuntimeWebSocketServer<WebSocketState>> =>
        this.serve(bound, initializer, children, topics, gate, settings, tls),
      /**
       * Active TLS settings for rollback
       */
      tls: settings.tls,
      /**
       * Whether simultaneous binds are allowed
       */
      reusePort: settings.reusePort ?? false,
      /**
       * Stops pending upgrades as the server shuts down
       */
      onStop,
    })
  }

  /**
   * Starts a runtime WebSocket server with upgrade and socket callbacks wired to channels
   * @param address host and port
   * @param initializer builds each pipeline
   * @param children open channels
   * @param topics shared with every channel
   * @param gate shared upgrade gate across reloads
   * @param settings captured server settings
   * @param tls certificates for wss, or undefined
   */
  private async serve(
    address: WebSocketBindOptions,
    initializer: ChannelSetup<WebSocketChannel>,
    children: Set<WebSocketChannel>,
    topics: WebSocketTopics,
    gate: UpgradeGate,
    settings: WebSocketBootstrapOptions,
    tls: RuntimeTlsOptions | undefined,
  ): Promise<RuntimeWebSocketServer<WebSocketState>> {
    const controlFrames = settings.controlFrames ?? false
    const pooled = settings.pooled ?? true
    let owner: RuntimeWebSocketServer<WebSocketState> | null = null

    owner = await Runtime.current.serveWebSocket<WebSocketState>({
      /**
       * Interface to bind
       */
      hostname: address.hostname ?? '0.0.0.0',
      /**
       * Port to bind, 0 for any
       */
      port: address.port,
      /**
       * Off unless asked for
       */
      reusePort: settings.reusePort ?? false,
      ...(tls === undefined ? {} : { tls }),
      /**
       * Upgrades requests for the path and turns away the rest
       * @param request the HTTP request
       * @param server runtime WebSocket server
       */
      fetch: (
        request: Request,
        server: RuntimeWebSocketServer<WebSocketState>,
      ): Response | undefined | Promise<Response | undefined> => {
        owner ??= server
        return gate.handle(request, server)
      },
      /**
       * WebSocket protocol settings and lifecycle callbacks
       */
      websocket: {
        /**
         * Biggest message a client may send
         */
        maxPayloadLength:
          settings.maxPayloadLength ??
          WebSocketBootstrap.defaultMaxPayloadLength,
        /**
         * Seconds before an idle socket closes
         */
        idleTimeout: settings.idleTimeout ?? 120,
        /**
         * Bytes queued before backpressure
         */
        backpressureLimit: topics.ceiling,
        /**
         * Whether to drop slow readers
         */
        closeOnBackpressureLimit: settings.closeOnBackpressureLimit ?? false,
        /**
         * Compression
         */
        perMessageDeflate: settings.perMessageDeflate ?? false,
        /**
         * Keep-alive pings
         */
        sendPings: settings.sendPings ?? true,
        /**
         * Builds the channel and its pipeline
         * @param socket the new socket
         */
        open: (socket: RuntimeWebSocket<WebSocketState>): void => {
          this.open(socket, initializer, children, topics, pooled, owner)
        },
        /**
         * Hands each message to the pipeline as a frame
         * @param socket the socket
         * @param message text or binary
         */
        message: (
          socket: RuntimeWebSocket<WebSocketState>,
          message: string | Uint8Array,
        ): void => {
          const channel = socket.data.channel
          if (channel === null) return

          if (typeof message === 'string') channel.receiveText(message)
          else channel.receiveBinary(message)
        },
        /**
         * Passes pings on as frames if asked to
         * @param socket the socket
         * @param data the ping payload
         */
        ping: (
          socket: RuntimeWebSocket<WebSocketState>,
          data: Uint8Array,
        ): void => {
          if (!controlFrames) return
          socket.data.channel?.receive(
            new PingWebSocketFrame(ByteBuf.wrap(data)),
            data.length,
          )
        },
        /**
         * Passes pongs on as frames if asked to
         * @param socket the socket
         * @param data the pong payload
         */
        pong: (
          socket: RuntimeWebSocket<WebSocketState>,
          data: Uint8Array,
        ): void => {
          if (!controlFrames) return
          socket.data.channel?.receive(
            new PongWebSocketFrame(ByteBuf.wrap(data)),
            data.length,
          )
        },
        /**
         * Room to send again
         * @param socket the socket
         */
        drain: (socket: RuntimeWebSocket<WebSocketState>): void => {
          socket.data.channel?.drained()
        },
        /**
         * Winds the channel down
         * @param socket the socket
         */
        close: (socket: RuntimeWebSocket<WebSocketState>): void => {
          gate.release(socket.data.address)
          socket.data.channel?.ended()
        },
      },
    })
    return owner
  }

  /**
   * Builds a socket's channel, runs setup and tells the pipeline the handshake is done
   * @param socket the new socket
   * @param initializer builds the pipeline
   * @param children open channels
   * @param topics shared with every channel
   * @param pooled whether binary frames are reused
   * @param owner server generation owning this socket, or null
   */
  private open(
    socket: RuntimeWebSocket<WebSocketState>,
    initializer: ChannelSetup<WebSocketChannel>,
    children: Set<WebSocketChannel>,
    topics: WebSocketTopics,
    pooled: boolean,
    owner: RuntimeWebSocketServer<WebSocketState> | null,
  ): void {
    const channel = new WebSocketChannel(
      socket,
      this.childSettings,
      topics,
      pooled,
      owner,
    )
    socket.data.channel = channel
    children.add(channel)
    void channel.closed.then((): void => {
      children.delete(channel)
    })

    channel.activate((): void => {
      initializer(channel)
    })
    if (!channel.isActive) return

    channel.pipeline.fireUserEventTriggered(
      WebSocketBootstrap.handshakeOf(socket.data),
    )
  }

  /**
   * The same event the JavaScript codec fires once a handshake is done
   * @param state what the upgrade carried
   */
  private static handshakeOf(
    state: WebSocketState,
  ): WebSocketHandshakeComplete {
    return new WebSocketHandshakeComplete(
      state.uri,
      new HttpHeaders(state.headers.entries()),
      state.subprotocol,
    )
  }
}
