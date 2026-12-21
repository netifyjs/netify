import type { RuntimeWebSocket } from '../socket/index.ts'

/**
 * WebSocket lifecycle callbacks and protocol limits
 */
export type RuntimeWebSocketHandler<T = unknown> = {
  /**
   * Largest message payload accepted in bytes
   */
  readonly maxPayloadLength: number

  /**
   * Seconds of inactivity before closing an idle socket
   */
  readonly idleTimeout: number

  /**
   * Outbound buffer ceiling in bytes
   */
  readonly backpressureLimit: number

  /**
   * Whether to drop sockets that exceed backpressureLimit
   */
  readonly closeOnBackpressureLimit: boolean

  /**
   * Whether permessage-deflate compression is negotiated
   */
  readonly perMessageDeflate: boolean

  /**
   * Whether keep-alive pings are sent automatically
   */
  readonly sendPings: boolean

  /**
   * Fires once the upgrade completes
   * @param socket newly opened WebSocket
   */
  readonly open: (socket: RuntimeWebSocket<T>) => void

  /**
   * Fires for each text or binary message
   * @param socket receiving WebSocket
   * @param message decoded text or binary bytes
   * @param byteLength UTF-8 size of a text message, if known
   */
  readonly message: (
    socket: RuntimeWebSocket<T>,
    message: string | Uint8Array,
    byteLength?: number,
  ) => void

  /**
   * Fires for each incoming ping frame
   * @param socket receiving WebSocket
   * @param data ping payload
   */
  readonly ping?:
    ((socket: RuntimeWebSocket<T>, data: Uint8Array) => void) | undefined

  /**
   * Fires for each incoming pong frame
   * @param socket receiving WebSocket
   * @param data pong payload
   */
  readonly pong?:
    ((socket: RuntimeWebSocket<T>, data: Uint8Array) => void) | undefined

  /**
   * Fires after write backpressure eases
   * @param socket writable WebSocket
   */
  readonly drain?: ((socket: RuntimeWebSocket<T>) => void) | undefined

  /**
   * Fires after the WebSocket closes
   * @param socket closed WebSocket
   * @param code RFC 6455 close code
   * @param reason close reason text
   */
  readonly close: (
    socket: RuntimeWebSocket<T>,
    code: number,
    reason: string,
  ) => void
}
