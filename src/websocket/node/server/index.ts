import * as net from 'node:net'
import * as tls from 'node:tls'
import type { Buffer } from 'node:buffer'

import { Channel } from '../../../channel/connection/index.ts'
import type { Outbound } from '../../../channel/outbound/contract/index.ts'
import type { OutboundEvents } from '../../../channel/outbound/events/index.ts'
import type { OutboundLimits } from '../../../channel/outbound/limits/index.ts'
import { StreamOutbound } from '../../../channel/outbound/stream/index.ts'
import type { Transport } from '../../../channel/transport/contract/index.ts'
import { HttpObjectAggregator } from '../../../codec/http/aggregator/index.ts'
import { HttpHeaders } from '../../../codec/http/headers/index.ts'
import type { FullHttpRequest } from '../../../codec/http/message/full/request/index.ts'
import { HttpServerCodec } from '../../../codec/http/server/index.ts'
import { WebSocketKey } from '../../../codec/websocket/key/index.ts'
import { WebSocketRequest } from '../../../codec/websocket/request/index.ts'
import type {
  RuntimeServeWebSocketOptions,
  RuntimeTimeout,
  RuntimeTlsOptions,
  RuntimeWebSocketHandler,
  RuntimeWebSocketServer,
  RuntimeWebSocketUpgradeOptions,
} from '../../../runtime/types/index.ts'
import { NodeTlsConverter } from '../../../runtime/node/tls/index.ts'
import type { NodeTopicBatch } from '../batch/index.ts'
import { NodeWebSocketIdleMonitor } from '../idle/index.ts'
import type { PendingUpgrade } from '../pending/index.ts'
import type { NodeWebSocketAdapter } from '../socket/index.ts'
import { NodeWebSocketTopics } from '../topics/index.ts'
import { NodeChannelTransport } from '../transport/index.ts'
import { NodeHttpUpgradeHandler } from '../upgrade/index.ts'

/**
 * Bound interface and port for the listener
 */
export type BoundAddress = {
  /**
   * Bound interface
   */
  hostname: string

  /**
   * Bound port number
   */
  port: number
}

/**
 * Node WebSocket server on Netify HTTP and frame codecs
 * @class
 */
export class NodeWebSocketServer<T> implements RuntimeWebSocketServer<T> {
  /**
   * Milliseconds allowed for an HTTP request before upgrade completes
   */
  private static readonly preUpgradeTimeoutMs: number = 10_000

  /**
   * Shared encoder for string socket chunks
   */
  private static readonly textEncoder: TextEncoder = new TextEncoder()

  /**
   * Optional in-place TLS reloader for wss servers
   */
  public readonly reloadTls: ((tls: RuntimeTlsOptions) => void) | undefined

  /**
   * WebSocket lifecycle callbacks and limits
   */
  public readonly webSocketHandler: RuntimeWebSocketHandler<T>

  /**
   * Underlying Node TCP or TLS server
   */
  private readonly server: net.Server

  /**
   * Bound interface and port holder
   */
  private readonly bound: BoundAddress

  /**
   * Caller HTTP upgrade gate
   */
  private readonly fetchHandler: RuntimeServeWebSocketOptions<T>['fetch']

  /**
   * Caller fault callback, or undefined
   */
  private readonly onError: RuntimeServeWebSocketOptions<T>['onError']

  /**
   * Pending requests inside fetch
   */
  private readonly pending: Map<Request, PendingUpgrade<T>>

  /**
   * Topic registry for pub-sub delivery
   */
  private readonly topics: NodeWebSocketTopics<T>

  /**
   * Active raw Node sockets for forced shutdown
   */
  private readonly rawSockets: Set<net.Socket>

  /**
   * Active upgraded WebSocket adapters
   */
  private readonly sockets: Set<NodeWebSocketAdapter<T>>

  /**
   * Shared idle sweep monitor, or null
   */
  private readonly idleMonitor: NodeWebSocketIdleMonitor | null

  /**
   * Whether it may not keep the process running
   */
  private isBackground: boolean

  /**
   * Settles once a stopped server has nobody left, or null before
   */
  private leaving: Promise<void> | null

  /**
   * @param server Node net or tls server
   * @param bound bound host and port holder
   * @param options server options
   * @param rawSockets tracked open TCP sockets
   * @param reloadTls optional TLS reloader
   */
  private constructor(
    server: net.Server,
    bound: BoundAddress,
    options: RuntimeServeWebSocketOptions<T>,
    rawSockets: Set<net.Socket>,
    reloadTls: ((tls: RuntimeTlsOptions) => void) | undefined,
  ) {
    this.server = server
    this.bound = bound
    this.fetchHandler = options.fetch
    this.onError = options.onError
    this.webSocketHandler = options.websocket
    this.pending = new Map<Request, PendingUpgrade<T>>()
    this.topics = new NodeWebSocketTopics<T>()
    this.rawSockets = rawSockets
    this.sockets = new Set<NodeWebSocketAdapter<T>>()
    this.reloadTls = reloadTls
    this.isBackground = false
    this.leaving = null
    this.idleMonitor =
      options.websocket.idleTimeout > 0
        ? new NodeWebSocketIdleMonitor(
            options.websocket.idleTimeout,
            options.websocket.sendPings,
            (tick: number, timeoutTicks: number, pingTicks: number): void => {
              this.sweepIdle(tick, timeoutTicks, pingTicks)
            },
          )
        : null
  }

  /**
   * Current monotonic idle sweep tick
   */
  public get idleTick(): number {
    return this.idleMonitor?.currentTick ?? 0
  }

  /**
   * Published frames waiting for the end of the turn
   */
  public get topicBatch(): NodeTopicBatch<T> {
    return this.topics.batch
  }

  /**
   * Bound interface
   */
  public get hostname(): string {
    return this.bound.hostname
  }

  /**
   * Bound port number
   */
  public get port(): number {
    return this.bound.port
  }

  /**
   * Starts a Node HTTP and WebSocket server
   * @param options bind settings, fetch gate and callbacks
   */
  public static async start<T>(
    options: RuntimeServeWebSocketOptions<T>,
  ): Promise<RuntimeWebSocketServer<T>> {
    const rawSockets = new Set<net.Socket>()
    const bound: BoundAddress = {
      hostname: options.hostname ?? '0.0.0.0',
      port: options.port,
    }

    let server: net.Server
    let tlsServer: tls.Server | null = null
    let reloadTls: ((nextTls: RuntimeTlsOptions) => void) | undefined =
      undefined

    if (options.tls !== undefined) {
      const tlsOptions: RuntimeTlsOptions =
        options.tls.handshakeTimeout !== undefined
          ? options.tls
          : {
              ...options.tls,
              /**
               * Maximum milliseconds for the TLS handshake
               */
              handshakeTimeout: NodeWebSocketServer.preUpgradeTimeoutMs,
            }
      const converted =
        await NodeTlsConverter.from(tlsOptions).toServerOptions()
      tlsServer = tls.createServer(converted)
      server = tlsServer
      reloadTls = (nextTls: RuntimeTlsOptions): void => {
        tlsServer?.setSecureContext(
          NodeTlsConverter.from(nextTls).toSecureContextSync(),
        )
      }
    } else {
      server = net.createServer({
        /**
         * Full close behaviour
         */
        allowHalfOpen: false,
      })
    }

    const instance = new NodeWebSocketServer<T>(
      server,
      bound,
      options,
      rawSockets,
      reloadTls,
    )

    const trackRaw = (raw: net.Socket): void => {
      rawSockets.add(raw)
      if (instance.isBackground) raw.unref()

      raw.once('close', (): void => {
        rawSockets.delete(raw)
      })
    }

    if (tlsServer !== null) {
      tlsServer.on('connection', (raw: net.Socket): void => {
        trackRaw(raw)
      })
      tlsServer.on('secureConnection', (raw: tls.TLSSocket): void => {
        trackRaw(raw)
        instance.attachConnection(raw, true)
      })
    } else {
      server.on('connection', (raw: net.Socket): void => {
        trackRaw(raw)
        instance.attachConnection(raw, false)
      })
    }

    await NodeWebSocketServer.listenServer(server, options, bound)
    return instance
  }

  /**
   * Settles once a stopped server has nobody left, or null before
   */
  public get emptied(): Promise<void> | null {
    return this.leaving
  }

  /**
   * Stops accepting requests
   * @param closeActiveConnections drop open sockets as well
   */
  public stop(closeActiveConnections?: boolean): void {
    this.idleMonitor?.stop()
    this.leaving ??= new Promise<void>((resolve: () => void): void => {
      this.server.close((): void => {
        resolve()
      })
    })
    if (closeActiveConnections !== true) return

    for (const socket of [...this.sockets]) {
      socket.terminate()
    }

    for (const raw of [...this.rawSockets]) {
      raw.destroy()
    }
  }

  /**
   * Lets the process exit with sockets still connected
   */
  public unref(): void {
    this.isBackground = true
    this.server.unref()
    for (const raw of this.rawSockets) raw.unref()
  }

  /**
   * Publishes a message to a topic
   * @param topic topic name
   * @param message binary or text payload
   */
  public publish(topic: string, message: Uint8Array | string): number {
    return this.topics.publish(topic, message, null)
  }

  /**
   * Counts sockets currently subscribed to a topic
   * @param topic topic name
   */
  public subscriberCount(topic: string): number {
    return this.topics.subscriberCount(topic)
  }

  /**
   * Peer IP for an active fetch request, or null
   * @param request incoming request
   */
  public requestIP(request: Request): { readonly address: string } | null {
    const entry = this.pending.get(request)
    if (entry === undefined) return null

    return { address: entry.remoteAddress }
  }

  /**
   * Accepts a valid WebSocket upgrade request
   * @param request incoming request
   * @param options state and extra headers
   */
  public upgrade(
    request: Request,
    options: RuntimeWebSocketUpgradeOptions<T>,
  ): boolean {
    const entry = this.pending.get(request)
    if (
      entry === undefined ||
      entry.upgraded ||
      !entry.channel.isActive ||
      entry.raw.destroyed
    ) {
      return false
    }

    const incoming = entry.request
    const rawKey = incoming.headers.getOnly('sec-websocket-key')
    if (typeof rawKey !== 'string') return false

    const key = new WebSocketKey(HttpHeaders.trim(rawKey))
    if (NodeWebSocketServer.refusal(incoming, key) !== null) return false

    if (options.headers !== undefined) {
      NodeHttpUpgradeHandler.validateHeaders(options.headers)
    }

    entry.accept = key.accept()
    entry.upgraded = true
    entry.options = options
    return true
  }

  /**
   * Tracks an in-flight request for upgrade and IP lookup
   * @param request Fetch Request
   * @param pending upgrade state
   */
  public registerPending(request: Request, pending: PendingUpgrade<T>): void {
    this.pending.set(request, pending)
  }

  /**
   * Clears an in-flight request after fetch settles
   * @param request Fetch Request
   */
  public clearPending(request: Request): void {
    this.pending.delete(request)
  }

  /**
   * Invokes the user-supplied fetch handler
   * @param request Fetch Request
   */
  public invokeFetch(
    request: Request,
  ): Response | undefined | Promise<Response | undefined> {
    return this.fetchHandler(request, this)
  }

  /**
   * Passes a fault on to the caller
   * @param error what went wrong
   */
  public reportError(error: unknown): void {
    this.onError?.(error)
  }

  /**
   * Tracks an upgraded WebSocket adapter
   * @param socket active WebSocket
   */
  public addSocket(socket: NodeWebSocketAdapter<T>): void {
    this.sockets.add(socket)
    if (this.sockets.size === 1) this.idleMonitor?.start()
  }

  /**
   * Untracks a closed WebSocket adapter
   * @param socket closed WebSocket
   */
  public removeSocket(socket: NodeWebSocketAdapter<T>): void {
    this.sockets.delete(socket)
    if (this.sockets.size === 0) this.idleMonitor?.stop()
  }

  /**
   * Adds a subscriber to a topic
   * @param topic topic name
   * @param socket subscriber
   */
  public addSubscription(topic: string, socket: NodeWebSocketAdapter<T>): void {
    this.topics.add(topic, socket)
  }

  /**
   * Removes a subscriber from a topic
   * @param topic topic name
   * @param socket subscriber
   */
  public removeSubscription(
    topic: string,
    socket: NodeWebSocketAdapter<T>,
  ): void {
    this.topics.remove(topic, socket)
  }

  /**
   * Publishes to topic subscribers
   * @param topic topic name
   * @param message binary or text payload
   * @param excluded socket to skip, or null
   */
  public publishExcluding(
    topic: string,
    message: Uint8Array | string,
    excluded: NodeWebSocketAdapter<T> | null,
  ): number {
    return this.topics.publish(topic, message, excluded)
  }

  /**
   * Sweeps active sockets against the shared idle tick counter
   * @param tick current server sweep tick
   * @param timeoutTicks ticks allowed before closing
   * @param pingTicks ticks before emitting a keep-alive ping, or 0
   */
  private sweepIdle(
    tick: number,
    timeoutTicks: number,
    pingTicks: number,
  ): void {
    for (const socket of this.sockets) {
      socket.checkIdle(tick, timeoutTicks, pingTicks)
    }
  }

  /**
   * Wires an HTTP pipeline onto an accepted Node socket
   * @param raw Node socket
   * @param secure whether TLS is active
   */
  private attachConnection(raw: net.Socket, secure: boolean): void {
    raw.setNoDelay(true)

    let preUpgradeTimer: RuntimeTimeout | null = setTimeout((): void => {
      preUpgradeTimer = null
      raw.destroy()
    }, NodeWebSocketServer.preUpgradeTimeoutMs)
    preUpgradeTimer.unref()

    const clearPreUpgradeTimer = (): void => {
      if (preUpgradeTimer === null) return

      clearTimeout(preUpgradeTimer)
      preUpgradeTimer = null
    }

    const transport = new NodeChannelTransport(raw)
    const holder: { outbound: Outbound | null } = { outbound: null }
    const channel = new Channel(transport, {
      /**
       * Captures the stream outbound for synchronous cork flushes
       * @param target socket transport
       * @param limits outbound water marks
       * @param events outbound callbacks
       */
      outbound: (
        target: Transport,
        limits: OutboundLimits,
        events: OutboundEvents,
      ): Outbound => {
        const created = StreamOutbound.of(target, limits, events)
        holder.outbound = created
        return created
      },
      /**
       * Left to the socket's own backpressure limit
       */
      maxPendingBytes: Number.MAX_SAFE_INTEGER,
    })
    const activeOutbound = holder.outbound
    if (activeOutbound === null) {
      clearPreUpgradeTimer()
      raw.destroy()
      return
    }

    let upgradedSocket: NodeWebSocketAdapter<T> | null = null

    channel.activate((): void => {
      channel.pipeline.addLast<HttpServerCodec>('http', new HttpServerCodec())
      channel.pipeline.addLast<HttpObjectAggregator>(
        'aggregator',
        new HttpObjectAggregator(64 * 1024),
      )
      channel.pipeline.addLast<NodeHttpUpgradeHandler<T>>(
        'upgrade',
        new NodeHttpUpgradeHandler<T>(
          this,
          channel,
          activeOutbound,
          transport,
          raw,
          secure,
          (socket: NodeWebSocketAdapter<T>): void => {
            clearPreUpgradeTimer()
            upgradedSocket = socket
          },
        ),
      )
    })

    raw.on('data', (chunk: Buffer | string): void => {
      const bytes: Uint8Array =
        typeof chunk === 'string'
          ? NodeWebSocketServer.textEncoder.encode(chunk)
          : chunk
      channel.receiveBytes(bytes)
    })

    raw.on('drain', (): void => {
      transport.markDrained()
      channel.drained()
      upgradedSocket?.notifyDrain()
    })

    raw.on('error', (): void => {
      channel.ended()
    })

    raw.once('close', (): void => {
      clearPreUpgradeTimer()
      channel.ended()
      upgradedSocket?.finishClose()
    })
  }

  /**
   * Why an upgrade can't go ahead, or null
   * @param incoming decoded HTTP request
   * @param key parsed Sec-WebSocket-Key
   */
  private static refusal(
    incoming: FullHttpRequest,
    key: WebSocketKey,
  ): string | null {
    if (!incoming.headers.hasToken('upgrade', 'websocket')) {
      return 'Upgrade header is invalid'
    }

    const version = incoming.headers.getOnly('sec-websocket-version')
    if (typeof version !== 'string' || HttpHeaders.trim(version) !== '13') {
      return 'Version header is invalid'
    }

    return WebSocketRequest.shared.refusal(incoming, key)
  }

  /**
   * Binds the server and populates the bound address holder
   * @param server created server
   * @param options bind options
   * @param bound mutable host and port holder
   */
  private static listenServer<T>(
    server: net.Server,
    options: RuntimeServeWebSocketOptions<T>,
    bound: BoundAddress,
  ): Promise<void> {
    return new Promise<void>(
      (resolve: () => void, reject: (error: Error) => void): void => {
        const onListenError = (error: Error): void => {
          reject(error)
        }
        server.once('error', onListenError)

        const host = options.hostname ?? '0.0.0.0'
        const listenOptions: net.ListenOptions = {
          /**
           * Interface to bind
           */
          host,
          /**
           * Port to bind
           */
          port: options.port,
          ...(options.reusePort === true ? { reusePort: true } : {}),
        }

        server.listen(listenOptions, (): void => {
          server.removeListener('error', onListenError)
          server.on('error', (error: Error): void => {
            options.onError?.(error)
          })

          const address = server.address()
          bound.hostname =
            typeof address === 'string' ? address : (address?.address ?? host)
          bound.port =
            typeof address === 'string' ? 0 : (address?.port ?? options.port)
          resolve()
        })
      },
    )
  }
}
