import type * as net from 'node:net'

import type { Channel } from '../../../channel/index.ts'
import type { FullHttpRequest } from '../../../codec/http/message/full/request/index.ts'
import type { RuntimeWebSocketUpgradeOptions } from '../../../runtime/types/index.ts'

/**
 * Pending HTTP upgrade state associated with a Request during fetch
 */
export type PendingUpgrade<T> = {
  /**
   * Peer IP address
   */
  readonly remoteAddress: string

  /**
   * Decoded HTTP request
   */
  readonly request: FullHttpRequest

  /**
   * Underlying Netify channel for the request
   */
  readonly channel: Channel

  /**
   * Underlying Node socket for the request
   */
  readonly raw: net.Socket

  /**
   * Whether server.upgrade accepted this request
   */
  upgraded: boolean

  /**
   * Computed Sec-WebSocket-Accept header value
   */
  accept: string

  /**
   * Upgrade data and optional response headers, or null
   */
  options: RuntimeWebSocketUpgradeOptions<T> | null
}
