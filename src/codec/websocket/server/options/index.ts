/**
 * Settings for WebSocketServerProtocolHandler
 */
export type WebSocketServerOptions = {
  /**
   * Upgrades are accepted on this path, ignoring the query string
   */
  readonly path: string

  /**
   * Subprotocols it agrees to, none by default
   */
  readonly subprotocols?: readonly string[]

  /**
   * Payload cap for inbound frames, 64 KiB by default
   */
  readonly maxFramePayloadLength?: number

  /**
   * Cumulative payload cap across fragmented messages, 16x frame cap by default
   */
  readonly maxMessagePayloadLength?: number

  /**
   * Allowed Origin header values or predicate, accepts any origin by default
   */
  readonly allowedOrigins?: readonly string[] | ((origin: string) => boolean)

  /**
   * Automatically reply to Ping frames with Pong, true by default
   */
  readonly autoPong?: boolean

  /**
   * Hand out frames as slices of the read buffer, on by default
   */
  readonly inPlace?: boolean
}
