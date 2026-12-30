import type { ProbedThread } from '../../../inspection/thread/index.ts'
import type {
  RuntimeServeWebSocketOptions,
  RuntimeThread,
  RuntimeTlsOptions,
  RuntimeWebSocketServer,
  RuntimeWebSocketUpgradeOptions,
} from '../../../runtime/types/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import type { ThreadLinkEvents } from '../../../threads/link/index.ts'
import { ThreadPool } from '../../../threads/pool/index.ts'
import type { WebSocketState } from '../../transport/index.ts'
import { WebSocketThreadLink } from '../link/index.ts'
import type { WebSocketThreadSetup } from '../setup/index.ts'
import type { WebSocketThreadUpgrade } from '../upgrade/index.ts'

/**
 * Request waiting for a verdict
 */
type Pending = {
  /**
   * Thread it came through
   */
  readonly link: WebSocketThreadLink

  /**
   * Its id on that thread
   */
  readonly id: number

  /**
   * Peer IP
   */
  readonly address: string
}

/**
 * How many threads and what each socket may hold
 */
export type WebSocketThreadLimits = {
  /**
   * Threads holding the connections
   */
  readonly threads: number

  /**
   * Bytes held for a socket before its topics are parked
   */
  readonly parkLimit: number

  /**
   * Bytes that may wait for one socket
   */
  readonly maxPendingBytes: number
}

/**
 * WebSocket server whose connections live on other threads
 * @class
 */
export class WebSocketThreadServer implements RuntimeWebSocketServer<WebSocketState> {
  /**
   * Swaps certificates, or undefined for a plain server
   */
  public readonly reloadTls:
    ((tls: RuntimeTlsOptions) => Promise<void>) | undefined

  /**
   * Address and callbacks
   */
  private readonly options: RuntimeServeWebSocketOptions<WebSocketState>

  /**
   * The threads
   */
  private readonly pool: ThreadPool<WebSocketThreadSetup, WebSocketThreadLink>

  /**
   * Requests waiting for a verdict
   */
  private readonly pending: Map<Request, Pending>

  /**
   * @param options address and callbacks
   * @param limits threads and what each socket may hold
   */
  private constructor(
    options: RuntimeServeWebSocketOptions<WebSocketState>,
    limits: WebSocketThreadLimits,
  ) {
    this.options = options
    this.pool = new ThreadPool<WebSocketThreadSetup, WebSocketThreadLink>({
      /**
       * How many
       */
      threads: limits.threads,
      /**
       * What each one starts with
       */
      setup: WebSocketThreadServer.setup(options, limits),
      /**
       * Wires a new thread up
       * @param thread the thread
       * @param events who its link reports to
       */
      connect: (
        thread: RuntimeThread,
        events: ThreadLinkEvents,
      ): WebSocketThreadLink => this.connect(thread, events),
      /**
       * Passes a fault on
       * @param error what went wrong
       */
      failed: (error: unknown): void => {
        options.onError?.(error)
      },
    })
    this.pending = new Map<Request, Pending>()
    this.reloadTls =
      options.tls === undefined
        ? undefined
        : (tls: RuntimeTlsOptions): Promise<void> => this.pool.swap(tls)
  }

  /**
   * Starts the threads and waits for them to listen
   * @param options address and callbacks
   * @param limits threads and what each socket may hold
   */
  public static async open(
    options: RuntimeServeWebSocketOptions<WebSocketState>,
    limits: WebSocketThreadLimits,
  ): Promise<WebSocketThreadServer> {
    const server = new WebSocketThreadServer(options, limits)

    await server.pool.start()
    return server
  }

  /**
   * Bound interface
   */
  public get hostname(): string {
    return this.pool.hostname
  }

  /**
   * Bound port
   */
  public get port(): number {
    return this.pool.port
  }

  /**
   * How each thread is doing
   */
  public threads(): readonly ProbedThread[] {
    return this.pool.read(true)
  }

  /**
   * Stops accepting and settles once the threads are gone
   * @param closeActiveConnections cut open sockets off as well
   */
  public stop(closeActiveConnections = false): Promise<void> {
    return this.pool.stop(closeActiveConnections)
  }

  /**
   * Lets the process exit while the server is open
   */
  public unref(): void {
    this.pool.unref()
  }

  /**
   * Publishes to everyone on a topic
   * @param topic the topic
   * @param message bytes or text
   */
  public publish(topic: string, message: Uint8Array | string): number {
    return this.spread(null, 0, topic, message)
  }

  /**
   * Subscribers on a topic
   * @param topic the topic
   */
  public subscriberCount(topic: string): number {
    let count = 0
    for (const link of this.pool.links)
      count += link?.subscriberCount(topic) ?? 0

    return count
  }

  /**
   * Peer IP of a waiting request, or null
   * @param request the request
   */
  public requestIP(request: Request): { readonly address: string } | null {
    return this.pending.get(request) ?? null
  }

  /**
   * Lets a waiting request in
   * @param request the request
   * @param options state and extra headers
   */
  public upgrade(
    request: Request,
    options: RuntimeWebSocketUpgradeOptions<WebSocketState>,
  ): boolean {
    const pending = this.pending.get(request)
    if (pending === undefined) return false

    this.pending.delete(request)
    return pending.link.accept(pending.id, options.data, options.headers)
  }

  /**
   * What each thread is set up with
   * @param options address and callbacks
   * @param limits what each socket may hold
   */
  private static setup(
    options: RuntimeServeWebSocketOptions<WebSocketState>,
    limits: WebSocketThreadLimits,
  ): WebSocketThreadSetup {
    const { websocket } = options

    return {
      /**
       * Interface to bind
       */
      hostname: options.hostname ?? '0.0.0.0',
      /**
       * Port to bind, 0 for any
       */
      port: options.port,
      ...(options.tls === undefined ? {} : { tls: options.tls }),
      /**
       * Biggest message a client may send
       */
      maxPayloadLength: websocket.maxPayloadLength,
      /**
       * Seconds before an idle socket closes
       */
      idleTimeout: websocket.idleTimeout,
      /**
       * Bytes the runtime may hold per socket
       */
      backpressureLimit: websocket.backpressureLimit,
      /**
       * Whether slow readers are dropped
       */
      closeOnBackpressureLimit: websocket.closeOnBackpressureLimit,
      /**
       * Compression
       */
      perMessageDeflate: websocket.perMessageDeflate,
      /**
       * Keep-alive pings
       */
      sendPings: websocket.sendPings,
      /**
       * Whether anybody listens for pings and pongs
       */
      controlFrames:
        websocket.ping !== undefined || websocket.pong !== undefined,
      /**
       * Bytes held per socket before topics are parked
       */
      parkLimit: limits.parkLimit,
      /**
       * Bytes that may wait for one socket
       */
      maxPendingBytes: limits.maxPendingBytes,
    }
  }

  /**
   * Wires a new thread up
   * @param thread the thread
   * @param events who its link reports to
   */
  private connect(
    thread: RuntimeThread,
    events: ThreadLinkEvents,
  ): WebSocketThreadLink {
    return new WebSocketThreadLink(thread, events, this.options.websocket, {
      /**
       * Asks the gate about a request
       * @param link thread it came through
       * @param id its id there
       * @param upgrade what the client asked for
       */
      requested: (
        link: WebSocketThreadLink,
        id: number,
        upgrade: WebSocketThreadUpgrade,
      ): void => {
        void this.decide(link, id, upgrade)
      },
      /**
       * Publishes for a socket
       * @param link thread holding it
       * @param id its id there
       * @param topic the topic
       * @param message bytes or text
       */
      published: (
        link: WebSocketThreadLink,
        id: number,
        topic: string,
        message: Uint8Array | string,
      ): number => this.spread(link, id, topic, message),
    })
  }

  /**
   * Asks the upgrade gate about a request
   * @param link thread it came through
   * @param id its id on that thread
   * @param upgrade what the client asked for
   */
  private async decide(
    link: WebSocketThreadLink,
    id: number,
    upgrade: WebSocketThreadUpgrade,
  ): Promise<void> {
    let request: Request | null = null
    try {
      request = new Request(upgrade.url, {
        method: upgrade.method,
        headers: upgrade.headers as [string, string][],
      })
      this.pending.set(request, { link, id, address: upgrade.address })

      const response = await this.options.fetch(request, this)
      if (response !== undefined) link.reject(id, response.status)
    } catch (error) {
      link.reject(id, 500)
      this.options.onError?.(error)
    } finally {
      if (request !== null) this.pending.delete(request)
    }
  }

  /**
   * Hands a message to every thread with subscribers
   * @param from thread of the socket publishing it, or null
   * @param except the socket publishing it, or 0
   * @param topic the topic
   * @param message bytes or text
   */
  private spread(
    from: WebSocketThreadLink | null,
    except: number,
    topic: string,
    message: Uint8Array | string,
  ): number {
    const isText = typeof message === 'string'
    const kind = isText ? ThreadKind.publishText : ThreadKind.publishBinary
    let content: Uint8Array | null = null
    let isFull = false

    for (const link of this.pool.links) {
      if (link === null || link.subscriberCount(topic) === 0) continue
      if (link === from && link.isAlone(except, topic)) continue

      content ??= isText ? Buffer.from(message, 'utf8') : message
      link.publish(kind, link === from ? except : 0, topic, content)
      if (link.outbox.isFull) isFull = true
    }

    if (content === null) return 0
    return isFull ? -1 : content.length
  }
}
