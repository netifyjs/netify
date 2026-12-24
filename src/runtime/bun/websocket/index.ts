import type { RuntimeServeWebSocketOptions } from '../../types/websocket/options/index.ts'
import type { RuntimeWebSocketServer } from '../../types/websocket/server/index.ts'
import type { RuntimeWebSocketUpgradeOptions } from '../../types/websocket/upgrade/index.ts'
import type { BunGlobal } from '../native/global/index.ts'
import type { NativeBunServer } from '../native/server/index.ts'

/**
 * Wrapper around a native Bun WebSocket server
 * @class
 */
export class BunWebSocketServerAdapter<T> implements RuntimeWebSocketServer<T> {
  /**
   * Underlying Bun server
   */
  private readonly raw: NativeBunServer<T>

  /**
   * Fallback interface
   */
  private readonly fallbackHostname: string

  /**
   * Fallback port
   */
  private readonly fallbackPort: number

  /**
   * Settles once a stopped server has nobody left, or null before
   */
  private leaving: Promise<void> | null

  /**
   * @param raw native Bun server
   * @param fallbackHostname requested interface
   * @param fallbackPort requested port
   */
  public constructor(
    raw: NativeBunServer<T>,
    fallbackHostname: string,
    fallbackPort: number,
  ) {
    this.raw = raw
    this.fallbackHostname = fallbackHostname
    this.fallbackPort = fallbackPort
    this.leaving = null
  }

  /**
   * Settles once a stopped server has nobody left, or null before
   */
  public get emptied(): Promise<void> | null {
    return this.leaving
  }

  /**
   * Starts a native WebSocket server via Bun.serve
   * @param bun native Bun namespace
   * @param options bind address, fetch gate and WebSocket callbacks
   */
  public static serve<T>(
    bun: BunGlobal,
    options: RuntimeServeWebSocketOptions<T>,
  ): Promise<RuntimeWebSocketServer<T>> {
    const hostname = options.hostname ?? '0.0.0.0'
    const handler = options.websocket
    let serverAdapter: BunWebSocketServerAdapter<T> | null = null

    const raw = bun.serve<T>({
      /**
       * Bound interface
       */
      hostname,
      /**
       * Bound port
       */
      port: options.port,
      /**
       * Port sharing flag
       */
      reusePort: options.reusePort ?? false,
      ...(options.tls === undefined ? {} : { tls: options.tls }),
      /**
       * HTTP upgrade gate
       */
      fetch: (
        request: Request,
      ): Response | undefined | Promise<Response | undefined> => {
        if (serverAdapter === null) {
          return new Response(null, { status: 503 })
        }

        return options.fetch(request, serverAdapter)
      },
      ...(options.onError === undefined
        ? {}
        : {
            /**
             * Reports a fault and answers for it
             * @param error what went wrong
             */
            error: (error: unknown): Response => {
              options.onError?.(error)
              return new Response(null, { status: 500 })
            },
          }),
      /**
       * WebSocket lifecycle handlers
       */
      websocket: {
        /**
         * Maximum message length
         */
        maxPayloadLength: handler.maxPayloadLength,
        /**
         * Idle timeout in seconds
         */
        idleTimeout: handler.idleTimeout,
        /**
         * Outbound buffer ceiling
         */
        backpressureLimit: handler.backpressureLimit,
        /**
         * Drop slow readers on ceiling
         */
        closeOnBackpressureLimit: handler.closeOnBackpressureLimit,
        /**
         * Per-message deflate toggle
         */
        perMessageDeflate: handler.perMessageDeflate,
        /**
         * Automatic keep-alive pings
         */
        sendPings: handler.sendPings,
        /**
         * Socket opened
         */
        open: handler.open,
        /**
         * Incoming text or binary message
         */
        message: handler.message,
        ...(handler.ping === undefined
          ? {}
          : {
              /**
               * Incoming ping frame
               */
              ping: handler.ping,
            }),
        ...(handler.pong === undefined
          ? {}
          : {
              /**
               * Incoming pong frame
               */
              pong: handler.pong,
            }),
        ...(handler.drain === undefined
          ? {}
          : {
              /**
               * Outbound buffer drained
               */
              drain: handler.drain,
            }),
        /**
         * Socket closed
         */
        close: handler.close,
      },
    })

    serverAdapter = new BunWebSocketServerAdapter<T>(
      raw,
      hostname,
      options.port,
    )
    return Promise.resolve<RuntimeWebSocketServer<T>>(serverAdapter)
  }

  /**
   * Bound interface
   */
  public get hostname(): string {
    return this.raw.hostname ?? this.fallbackHostname
  }

  /**
   * Bound port number
   */
  public get port(): number {
    return this.raw.port ?? this.fallbackPort
  }

  /**
   * Stops the server
   * @param closeActiveConnections drop active connections as well
   */
  public stop(closeActiveConnections?: boolean): void {
    this.leaving = this.raw.stop(closeActiveConnections)
  }

  /**
   * Lets the process exit with sockets still connected
   */
  public unref(): void {
    this.raw.unref()
  }

  /**
   * Publishes a message to all topic subscribers
   * @param topic topic name
   * @param message payload to publish
   */
  public publish(topic: string, message: Uint8Array | string): number {
    return this.raw.publish(topic, message)
  }

  /**
   * Returns subscriber count for a topic
   * @param topic topic name
   */
  public subscriberCount(topic: string): number {
    return this.raw.subscriberCount(topic)
  }

  /**
   * Returns peer IP for a request, or null
   * @param request incoming request
   */
  public requestIP(request: Request): { readonly address: string } | null {
    return this.raw.requestIP(request)
  }

  /**
   * Upgrades an HTTP request to a WebSocket
   * @param request incoming request
   * @param options upgrade state and optional headers
   */
  public upgrade(
    request: Request,
    options: RuntimeWebSocketUpgradeOptions<T>,
  ): boolean {
    return this.raw.upgrade(request, {
      /**
       * Caller-owned socket state
       */
      data: options.data,
      ...(options.headers === undefined ? {} : { headers: options.headers }),
    })
  }
}
