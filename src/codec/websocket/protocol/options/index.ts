/**
 * Shared behaviour options for WebSocketProtocolHandler
 */
export type WebSocketProtocolOptions = {
  /**
   * Automatically reply to Ping frames with Pong, true by default
   */
  readonly autoPong?: boolean
}
