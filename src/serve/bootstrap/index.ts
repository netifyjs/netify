import type { Server, ServerWebSocket, TLSOptions } from 'bun'

import { ByteBuf } from '../../buffer/index.ts'
import type { ChannelOptions } from '../../channel/index.ts'
import type { ChannelHandler } from '../../channel/handler/index.ts'
import { ShutdownEvent } from '../../channel/shutdown/index.ts'
import {
  ChannelInitializer,
  type ChannelSetup,
} from '../../channel/initializer/index.ts'
import { HttpHeaders } from '../../codec/http/headers/index.ts'
import { PingWebSocketFrame } from '../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../codec/websocket/frame/pong/index.ts'
import { TextWebSocketFrame } from '../../codec/websocket/frame/text/index.ts'
import { WebSocketHandshakeComplete } from '../../codec/websocket/handshake/index.ts'
import { ConsoleLogger } from '../../logger/index.ts'
import { WebSocketChannel } from '../channel/index.ts'
import { UpgradeGate, type UpgradeHandler } from '../gate/index.ts'
import { WebSocketOutbox } from '../outbox/index.ts'
import { WebSocketTopics } from '../topics/index.ts'
import type { WebSocketState } from '../transport/index.ts'
import { WebSocketFrameWriter } from '../writer/index.ts'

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
  readonly tls?: TLSOptions

  /**
   * Lets several processes share the port
   */
  readonly reusePort?: boolean

  /**
   * Open connections allowed at once, extras get a 503
   */
  readonly maxConnections?: number

  /**
   * Biggest message a client may send, 1 MiB by default
   */
  readonly maxPayloadLength?: number

  /**
   * Seconds of silence before Bun closes the socket, 120 by default
   */
  readonly idleTimeout?: number

  /**
   * Bytes Bun queues per socket before netify holds sends back itself, 16 MiB by default
   */
  readonly backpressureLimit?: number

  /**
   * Close a socket that goes past backpressureLimit, off by default
   */
  readonly closeOnBackpressureLimit?: boolean

  /**
   * Drain time for a closing socket in ms
   */
  readonly closeTimeout?: number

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
   * Reuses each channel's binary frame once channelRead settles, true by default
   */
  readonly pooled?: boolean
}

/**
 * A running native WebSocket server
 * @class
 */
export class WebSocketServer {
  /**
   * The Bun server underneath
   */
  private readonly server: Server<WebSocketState>

  /**
   * Every open channel
   */
  private readonly children: Set<WebSocketChannel>

  /**
   * Looks after topics for backed up channels
   */
  private readonly topics: WebSocketTopics

  /**
   * Wraps the Bun server
   * @param server the Bun server
   * @param children shared with the bootstrap
   * @param topics shared with every channel
   */
  public constructor(
    server: Server<WebSocketState>,
    children: Set<WebSocketChannel>,
    topics: WebSocketTopics,
  ) {
    this.server = server
    this.children = children
    this.topics = topics
  }

  /**
   * The port it's listening on
   */
  public get port(): number {
    return this.server.port ?? 0
  }

  /**
   * The interface it's bound to
   */
  public get hostname(): string {
    return this.server.hostname ?? ''
  }

  /**
   * Every open channel
   */
  public get channels(): ReadonlySet<WebSocketChannel> {
    return this.children
  }

  /**
   * Sends to everyone on a topic, fanned out natively
   * @param topic the topic
   * @param content bytes go as binary, strings as text
   */
  public publish(
    topic: string,
    content: ByteBuf | Uint8Array | string,
  ): number {
    const message =
      content instanceof ByteBuf ? content.toUint8Array() : content
    WebSocketOutbox.release()
    this.topics.deliver(topic, message, null)

    return this.server.publish(topic, message)
  }

  /**
   * How many sockets are on a topic
   * @param topic the topic
   */
  public subscriberCount(topic: string): number {
    return this.server.subscriberCount(topic) + this.topics.count(topic)
  }

  /**
   * Stops accepting, tells every channel, waits for them to close, then closes the rest
   * @param timeout how long channels get in milliseconds
   */
  public async shutdownGracefully(timeout = 10000): Promise<void> {
    void this.server.stop(false)
    const channels = [...this.children]
    const deadline = Date.now() + timeout
    const event = new ShutdownEvent(deadline)
    for (const channel of channels) {
      void channel.pipeline.fireUserEventTriggered(event)
    }

    await WebSocketServer.within(
      Promise.allSettled(
        channels.map(
          (channel: WebSocketChannel): Promise<void> => channel.closed,
        ),
      ),
      timeout,
    )
    await this.close(Math.max(0, deadline - Date.now()))
  }

  /**
   * Stops listening and closes every channel
   * @param timeout drain time in ms
   */
  public async close(timeout = 10000): Promise<void> {
    const channels = [...this.children]

    await Promise.all(
      channels.map((channel: WebSocketChannel): Promise<void> =>
        channel.close(),
      ),
    )
    await WebSocketServer.within(
      Promise.all(
        channels.map(
          (channel: WebSocketChannel): Promise<undefined> => channel.drained,
        ),
      ),
      timeout,
    )
    await this.server.stop(true)
  }

  /**
   * Waits for the work or the timeout
   * @param work what to wait for
   * @param timeout longest wait in milliseconds
   */
  private static async within(
    work: Promise<unknown>,
    timeout: number,
  ): Promise<void> {
    const expiry = Promise.withResolvers<undefined>()
    const timer = setTimeout((): void => {
      expiry.resolve(undefined)
    }, timeout)

    try {
      await Promise.race<unknown>([work, expiry.promise])
    } finally {
      clearTimeout(timer)
    }
  }
}

/**
 * Builder for WebSocket servers on Bun.serve, framing runs natively and each socket gets a channel
 * @class
 */
export class WebSocketBootstrap {
  /**
   * Biggest message by default
   */
  public static readonly defaultMaxPayloadLength = 1024 * 1024

  /**
   * Null until childHandler is called, bind refuses to run without it
   */
  private initializer: ChannelInitializer<WebSocketChannel> | null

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
   * Adds this handler to every channel, usually a ChannelInitializer
   * @param handler an initializer, or any handler that's safe to share
   */
  public childHandler<T extends ChannelHandler>(handler: T): this

  /**
   * Runs this against every channel to build its pipeline
   * @param setup adds the handlers, may be async
   */
  public childHandler(setup: ChannelSetup<WebSocketChannel>): this

  /**
   * Remembers how to set up each channel
   * @param handler an initializer, a handler or a setup function
   */
  public childHandler(
    handler: ChannelHandler | ChannelSetup<WebSocketChannel>,
  ): this {
    this.initializer = ChannelInitializer.of<WebSocketChannel>(handler)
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
  public bind(address: WebSocketBindOptions): Promise<WebSocketServer> {
    const initializer = this.initializer
    if (initializer === null) {
      return Promise.reject(new Error('Handler is not set'))
    }

    const children = new Set<WebSocketChannel>()
    const topics = new WebSocketTopics()
    let server: Server<WebSocketState>
    try {
      server = this.serve(address, initializer, children, topics)
    } catch (cause) {
      return Promise.reject(new Error('Bind failed', { cause }))
    }

    return Promise.resolve(new WebSocketServer(server, children, topics))
  }

  /**
   * Calls Bun.serve with the upgrade and socket callbacks wired to channels
   * @param address host and port
   * @param initializer builds each pipeline
   * @param children open channels
   * @param topics shared with every channel
   */
  private serve(
    address: WebSocketBindOptions,
    initializer: ChannelInitializer<WebSocketChannel>,
    children: Set<WebSocketChannel>,
    topics: WebSocketTopics,
  ): Server<WebSocketState> {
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
       * Upgrade hook, or null
       */
      upgrade: settings.upgrade ?? null,
      /**
       * Same logger the channels get
       */
      logger,
      /**
       * Live channels
       */
      children,
    })
    const controlFrames = settings.controlFrames ?? false
    const pooled = settings.pooled ?? true

    return Bun.serve<WebSocketState>({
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
      ...(settings.tls === undefined ? {} : { tls: settings.tls }),
      /**
       * Upgrades requests for our path and turns away the rest
       * @param request the HTTP request
       * @param server the Bun server
       */
      fetch: (
        request: Request,
        server: Server<WebSocketState>,
      ): Response | undefined | Promise<Response | undefined> =>
        gate.handle(request, server),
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
        backpressureLimit: settings.backpressureLimit ?? 16 * 1024 * 1024,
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
        open: (socket: ServerWebSocket<WebSocketState>): void => {
          const channel = new WebSocketChannel(
            socket,
            childSettings,
            pooled,
            settings.closeTimeout,
            topics,
          )
          socket.data.channel = channel
          children.add(channel)
          channel.pipeline.addFirst<WebSocketFrameWriter>(
            'native',
            new WebSocketFrameWriter(channel),
          )

          void channel
            .activate((): void | Promise<void> =>
              initializer.initialize(channel),
            )
            .then(
              (): Promise<void> =>
                channel.execute((): Promise<void> =>
                  channel.pipeline.fireUserEventTriggered(
                    WebSocketBootstrap.handshakeOf(socket.data),
                  ),
                ),
              (error: unknown): void => {
                logger.warn(
                  { err: error, channel: channel.id },
                  'Channel setup failed',
                )
                void channel.close()
              },
            )
        },
        /**
         * Hands each message to the pipeline as a frame
         * @param socket the socket
         * @param message text or binary
         */
        message: (
          socket: ServerWebSocket<WebSocketState>,
          message: string | Buffer<ArrayBuffer>,
        ): void => {
          const channel = socket.data.channel
          if (channel === null) return

          channel.receiving = true
          try {
            if (typeof message === 'string') {
              void channel.handleMessage(
                new TextWebSocketFrame(message),
                Buffer.byteLength(message),
              )
            } else {
              channel.handleBinary(message)
            }
          } finally {
            channel.receiving = false
          }
        },
        /**
         * Passes pings on as frames when asked to, Bun answers them either way
         * @param socket the socket
         * @param data the ping payload
         */
        ping: (socket: ServerWebSocket<WebSocketState>, data: Buffer): void => {
          if (!controlFrames) return
          void socket.data.channel?.handleMessage(
            new PingWebSocketFrame(ByteBuf.wrap(data)),
          )
        },
        /**
         * Passes pongs on as frames when asked to
         * @param socket the socket
         * @param data the pong payload
         */
        pong: (socket: ServerWebSocket<WebSocketState>, data: Buffer): void => {
          if (!controlFrames) return
          void socket.data.channel?.handleMessage(
            new PongWebSocketFrame(ByteBuf.wrap(data)),
          )
        },
        /**
         * Room to send again
         * @param socket the socket
         */
        drain: (socket: ServerWebSocket<WebSocketState>): void => {
          socket.data.channel?.handleDrain()
        },
        /**
         * Winds the channel down
         * @param socket the socket
         */
        close: (socket: ServerWebSocket<WebSocketState>): void => {
          const channel = socket.data.channel
          if (channel === null) return
          children.delete(channel)
          void channel.handleClose()
        },
      },
    })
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
