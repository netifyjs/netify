import type { ProbedThread } from '../../../../inspection/thread/index.ts'
import type { RuntimeTlsOptions } from '../../tls/options/index.ts'
import type { RuntimeWebSocketUpgradeOptions } from '../upgrade/index.ts'

/**
 * WebSocket-capable HTTP server returned by serveWebSocket
 */
export type RuntimeWebSocketServer<T = unknown> = {
  /**
   * Bound interface
   */
  readonly hostname: string

  /**
   * Bound port number
   */
  readonly port: number

  /**
   * Settles once a stopped server has nobody left, or null before
   */
  readonly emptied?: Promise<void> | null

  /**
   * Stops accepting requests
   * @param closeActiveConnections drop open sockets as well
   */
  stop(closeActiveConnections?: boolean): void | Promise<void>

  /**
   * Lets the process exit while the server is still open
   */
  unref(): void

  /**
   * Publishes a message to all topic subscribers
   * @param topic topic name
   * @param message binary or text payload
   */
  publish(topic: string, message: Uint8Array | string): number

  /**
   * Subscribers on a topic
   * @param topic topic name
   */
  subscriberCount(topic: string): number

  /**
   * Peer IP for an incoming request, or null
   * @param request incoming request
   */
  requestIP(request: Request): { readonly address: string } | null

  /**
   * Upgrades an HTTP request to a WebSocket
   * @param request incoming request
   * @param options state and extra headers
   */
  upgrade(request: Request, options: RuntimeWebSocketUpgradeOptions<T>): boolean

  /**
   * Swaps TLS credentials in place
   * @param tls replacement certificates
   */
  readonly reloadTls?:
    ((tls: RuntimeTlsOptions) => void | Promise<void>) | undefined

  /**
   * How the threads that hold its connections are doing, if it has any
   */
  threads?(): readonly ProbedThread[]
}
