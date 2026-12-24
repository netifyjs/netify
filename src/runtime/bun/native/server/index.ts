import type { RuntimeHeadersInit } from '../../../types/websocket/headers/index.ts'

/**
 * Structural shape of a native Bun HTTP and WebSocket server
 */
export type NativeBunServer<T> = {
  /**
   * Bound interface
   */
  readonly hostname?: string

  /**
   * Bound port
   */
  readonly port?: number

  /**
   * Stops the server
   * @param closeActiveConnections drop open sockets as well
   */
  stop(closeActiveConnections?: boolean): Promise<void>

  /**
   * Lets the process exit while the server is still open
   */
  unref(): void

  /**
   * Publishes to all subscribers of a topic
   * @param topic topic name
   * @param message payload to publish
   */
  publish(topic: string, message: Uint8Array | string): number

  /**
   * Counts topic subscribers
   * @param topic topic name
   */
  subscriberCount(topic: string): number

  /**
   * Peer address for a request, or null
   * @param request incoming request
   */
  requestIP(request: Request): { readonly address: string } | null

  /**
   * Upgrades an HTTP request to WebSocket
   * @param request incoming request
   * @param options upgrade state and optional headers
   */
  upgrade(
    request: Request,
    options: {
      /**
       * Caller-owned socket state
       */
      readonly data: T

      /**
       * Extra upgrade response headers
       */
      readonly headers?: RuntimeHeadersInit
    },
  ): boolean
}
