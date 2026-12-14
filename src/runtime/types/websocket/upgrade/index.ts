import type { RuntimeHeadersInit } from '../headers/index.ts'

/**
 * Options passed to server.upgrade during an HTTP request
 */
export type RuntimeWebSocketUpgradeOptions<T = unknown> = {
  /**
   * State attached to the upgraded WebSocket
   */
  readonly data: T

  /**
   * Additional headers for the 101 Switching Protocols reply
   */
  readonly headers?: RuntimeHeadersInit | undefined
}
