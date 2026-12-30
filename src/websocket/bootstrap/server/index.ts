import { ServerChannel } from '../../../tcp/listener/index.ts'
import { ByteBuf } from '../../../buffer/index.ts'
import type {
  RuntimeTlsOptions,
  RuntimeWebSocketServer,
} from '../../../runtime/types/index.ts'
import type { Channel } from '../../../channel/index.ts'
import type { ChannelProbe } from '../../../inspection/channel/index.ts'
import type { ConnectionTransport } from '../../../inspection/connection/index.ts'
import type { ProbedThread } from '../../../inspection/thread/index.ts'
import { WebSocketChannel } from '../../channel/index.ts'
import { type WebSocketTopics } from '../../topics/index.ts'
import type { WebSocketState } from '../../transport/index.ts'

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

  /**
   * What to call a connection, or null for its address
   */
  readonly nameOf?: ((channel: WebSocketChannel) => string | null) | undefined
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
 * Starts a server on the bound address with the given certificates
 */
type Restart = NonNullable<WebSocketReloadOptions['restart']>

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
  private readonly restart: Restart | null

  /**
   * Active TLS settings used for rollback on failure, or null
   */
  private currentTls: RuntimeTlsOptions | null

  /**
   * Whether several listeners can bind the port together
   */
  private readonly reusePort: boolean

  /**
   * Hook called on stop, or null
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
      {
        /**
         * Bound interface
         */
        hostname: server.hostname,
        /**
         * Bound port
         */
        port: server.port,
      },
      children,
      (): void => {
        void server.stop(false)
      },
      {
        /**
         * What to call each connection
         * @param channel the connection
         */
        nameOf: (channel: Channel): string | null =>
          channel instanceof WebSocketChannel
            ? (options.nameOf?.(channel) ?? null)
            : null,
        /**
         * How clients connect to it
         */
        transport: 'websocket',
        /**
         * How its connection threads are doing
         */
        threads: (): readonly ProbedThread[] => server.threads?.() ?? [],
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
        await this.server.reloadTls(tls)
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

      const previous = this.server
      this.adopt(next)
      this.currentTls = tls
      this.retire(previous)
      return
    }

    const previous = this.server
    const previousTls = this.currentTls
    this.retire(previous)

    let next: RuntimeWebSocketServer<WebSocketState>
    try {
      next = await restart(tls)
    } catch (cause) {
      if (this.isOpen && previousTls !== null) {
        await this.rollBack(restart, previousTls)
      }

      throw new Error('TLS reload failed', { cause })
    }

    this.adopt(next)
    this.currentTls = tls
  }

  /**
   * Brings the server back up on the certificates it had
   * @param restart starts a server on the bound address
   * @param tls certificates in use before the reload
   */
  private async rollBack(
    restart: Restart,
    tls: RuntimeTlsOptions,
  ): Promise<void> {
    let previous: RuntimeWebSocketServer<WebSocketState>
    try {
      previous = await restart(tls)
    } catch (cause) {
      throw new Error('TLS reload rollback failed', { cause })
    }

    this.adopt(previous)
  }

  /**
   * Switches to a freshly started server, or stops it if closed meanwhile
   * @param next server that came up
   */
  private adopt(next: RuntimeWebSocketServer<WebSocketState>): void {
    if (!this.isOpen) {
      void next.stop(false)
      throw new Error('Server is closed')
    }

    this.server = next
    this.topics.addServer(next)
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

    return this.topics.publish(this.server, topic, message, null, this.server)
  }

  /**
   * Puts a connection under the glass
   * @param channel the connection
   * @param transport how it gets here
   * @param namer what to call it, or null
   * @param isNew whether it connected since the last look
   */
  protected override examine(
    channel: Channel,
    transport: ConnectionTransport,
    namer: ((channel: Channel) => string | null) | null,
    isNew: boolean,
  ): ChannelProbe {
    return channel instanceof WebSocketChannel
      ? channel.probe(namer, isNew)
      : super.examine(channel, transport, namer, isNew)
  }

  /**
   * How many sockets are on a topic
   * @param topic the topic
   */
  public subscriberCount(topic: string): number {
    const expected = this.topics.expected(topic)
    if (expected !== null) return expected

    let count = this.server.subscriberCount(topic) + this.topics.count(topic)
    for (const stale of this.retired) {
      count += stale.subscriberCount(topic)
    }

    return count
  }

  /**
   * Stops accepting new connections on the active and retired servers
   */
  protected override async stopAccepting(): Promise<void> {
    this.onStop?.()

    const stopping: Promise<void>[] = []
    for (const server of [this.server, ...this.retired]) {
      const stopped = WebSocketServer.stopQuietly(server)
      if (stopped !== undefined) stopping.push(stopped)
    }

    await Promise.all(stopping)
  }

  /**
   * Cuts off whoever is still connected to the active and retired servers
   */
  protected override cutOff(): void {
    for (const server of [this.server, ...this.retired]) {
      void server.stop(true)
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
   * Stops a server and waits for it, whether or not that works
   * @param target server to stop
   */
  private static stopQuietly(
    target: RuntimeWebSocketServer<WebSocketState>,
  ): Promise<void> | undefined {
    return WebSocketServer.stopServer(target)?.then(
      (): undefined => undefined,
      (): undefined => undefined,
    )
  }

  /**
   * Stops a server and returns its stop promise, or null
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
