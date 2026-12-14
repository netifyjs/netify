import type { WebSocketChannel } from '../../channel/index.ts'

/**
 * What each native WebSocket carries, the channel is filled in once it opens
 */
export type WebSocketState = {
  /**
   * The channel, or null
   */
  channel: WebSocketChannel | null

  /**
   * Path and query the client asked for
   */
  readonly uri: string

  /**
   * Request headers from the upgrade
   */
  readonly headers: Headers

  /**
   * Subprotocol the 101 response named, or null
   */
  readonly subprotocol: string | null

  /**
   * Whatever the upgrade hook attached, or null
   */
  readonly data: unknown

  /**
   * Peer IP the connection limits counted
   */
  readonly address: string
}
