import { ByteBuf } from '../../../buffer/index.ts'
import { Channel, type ChannelOptions } from '../../../channel/index.ts'
import type { ChannelSetup } from '../../../channel/setup/index.ts'
import { HttpHeaders } from '../../../codec/http/headers/index.ts'
import { PingWebSocketFrame } from '../../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../../codec/websocket/frame/pong/index.ts'
import { WebSocketHandshakeComplete } from '../../../codec/websocket/handshake/index.ts'
import { ConsoleLogger, type Logger } from '../../../logger/index.ts'
import { News } from '../../../news/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeServeWebSocketOptions,
  RuntimeTlsOptions,
  RuntimeWebSocket,
  RuntimeWebSocketServer,
} from '../../../runtime/types/index.ts'
import { WebSocketChannel } from '../../channel/index.ts'
import { UpgradeGate, type UpgradeHandler } from '../../gate/index.ts'
import { WebSocketOutbound } from '../../outbound/writer/index.ts'
import { TcpThreadListener } from '../../../tcp/threads/index.ts'
import { ThreadPool } from '../../../threads/pool/index.ts'
import { WebSocketThreadServer } from '../../threads/index.ts'
import { WebSocketTopics } from '../../topics/index.ts'
import type { WebSocketState } from '../../transport/index.ts'
import { WebSocketServer } from '../server/index.ts'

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
 * How the native server behaves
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
   * Shares the port across processes
   */
  readonly reusePort?: boolean

  /**
   * Threads that hold the connections, none by default
   */
  readonly threads?: number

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
   * Compress messages with permessage-deflate on Bun, off by default
   */
  readonly perMessageDeflate?: boolean

  /**
   * Ping idle sockets, on by default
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

  /**
   * What to call a connection, or null for its address
   */
  readonly nameOf?: (channel: WebSocketChannel) => string | null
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
    const server = await this.start(address)
    News.shared.listener(server)
    return server
  }

  /**
   * Starts the server
   * @param address host and port
   */
  private async start(address: WebSocketBindOptions): Promise<WebSocketServer> {
    const initializer = this.initializer
    if (initializer === null) throw new Error('Handler is not set')

    const settings = this.serverSettings
    const reason = ThreadPool.refusal(settings.threads)
    if (reason !== null) throw new RangeError(reason)

    const childSettings = this.childSettings
    const logger = childSettings.logger ?? new ConsoleLogger()
    if (
      settings.perMessageDeflate === true &&
      Runtime.current.name === 'node'
    ) {
      logger.warn({}, 'Compression is not supported on Node')
    }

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
      childSettings.flushDelay ?? 0,
    )
    let server: RuntimeWebSocketServer<WebSocketState>
    try {
      if (settings.threads !== undefined && settings.reusePort !== true) {
        await TcpThreadListener.claim(address.hostname, address.port)
      }

      server = await this.serve(
        address,
        initializer,
        children,
        topics,
        gate,
        settings,
        logger,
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
         * Stops pending upgrades on shutdown
         */
        onStop,
        /**
         * What to call each connection
         */
        nameOf: settings.nameOf,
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
        this.serve(
          bound,
          initializer,
          children,
          topics,
          gate,
          settings,
          logger,
          tls,
        ),
      /**
       * Active TLS settings for rollback
       */
      tls: settings.tls,
      /**
       * Whether simultaneous binds are allowed
       */
      reusePort:
        settings.threads !== undefined || (settings.reusePort ?? false),
      /**
       * Stops pending upgrades on shutdown
       */
      onStop,
      /**
       * What to call each connection
       */
      nameOf: settings.nameOf,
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
   * @param logger hears about server faults
   * @param tls certificates for wss, or undefined
   */
  private async serve(
    address: WebSocketBindOptions,
    initializer: ChannelSetup<WebSocketChannel>,
    children: Set<WebSocketChannel>,
    topics: WebSocketTopics,
    gate: UpgradeGate,
    settings: WebSocketBootstrapOptions,
    logger: Logger,
    tls: RuntimeTlsOptions | undefined,
  ): Promise<RuntimeWebSocketServer<WebSocketState>> {
    const controlFrames = settings.controlFrames ?? false
    const pooled = settings.pooled ?? true
    let owner: RuntimeWebSocketServer<WebSocketState> | null = null

    const options: RuntimeServeWebSocketOptions<WebSocketState> = {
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
       * Logs faults outside any channel
       * @param error what went wrong
       */
      onError: (error: unknown): void => {
        logger.warn({ err: error }, 'WebSocket server failed')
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
         * @param byteLength optional precomputed UTF-8 byte length
         */
        message: (
          socket: RuntimeWebSocket<WebSocketState>,
          message: string | Uint8Array,
          byteLength?: number,
        ): void => {
          const channel = socket.data.channel
          if (channel === null) return

          if (typeof message === 'string') {
            channel.receiveText(message, byteLength)
          } else {
            channel.receiveBinary(message)
          }
        },
        ...(controlFrames
          ? {
              /**
               * Passes pings on as frames
               * @param socket the socket
               * @param data the ping payload
               */
              ping: (
                socket: RuntimeWebSocket<WebSocketState>,
                data: Uint8Array,
              ): void => {
                socket.data.channel?.receive(
                  new PingWebSocketFrame(ByteBuf.wrap(data)),
                  data.length,
                )
              },
              /**
               * Passes pongs on as frames
               * @param socket the socket
               * @param data the pong payload
               */
              pong: (
                socket: RuntimeWebSocket<WebSocketState>,
                data: Uint8Array,
              ): void => {
                socket.data.channel?.receive(
                  new PongWebSocketFrame(ByteBuf.wrap(data)),
                  data.length,
                )
              },
            }
          : {}),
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
         * @param code RFC 6455 status
         */
        close: (
          socket: RuntimeWebSocket<WebSocketState>,
          code: number,
        ): void => {
          gate.release(socket.data.address)
          socket.data.channel?.ended(code)
        },
      },
    }
    owner =
      settings.threads === undefined
        ? await Runtime.current.serveWebSocket<WebSocketState>(options)
        : await WebSocketThreadServer.open(options, {
            /**
             * How many threads
             */
            threads: settings.threads,
            /**
             * Bytes held per socket before topics are parked
             */
            parkLimit: topics.limit,
            /**
             * Bytes that may wait for a socket
             */
            maxPendingBytes:
              this.childSettings.maxPendingBytes ??
              Channel.defaultMaxPendingBytes,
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
