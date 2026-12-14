import type { HttpHeaders } from '../../../http/headers/headers/index.ts'

/**
 * Settings for WebSocketClientProtocolHandler
 */
export type WebSocketClientOptions = {
  /**
   * Server URL, ws, wss, http and https all work
   */
  readonly uri: string

  /**
   * Subprotocols to ask for, in order of preference
   */
  readonly subprotocols?: readonly string[]

  /**
   * Added to the upgrade request
   */
  readonly headers?: HttpHeaders

  /**
   * Payload cap for inbound frames, 64 KiB by default
   */
  readonly maxFramePayloadLength?: number

  /**
   * Cumulative payload cap across fragmented messages, 16x frame cap by default
   */
  readonly maxMessagePayloadLength?: number

  /**
   * Automatically reply to Ping frames with Pong, true by default
   */
  readonly autoPong?: boolean

  /**
   * Hand out frames as slices of the read buffer, on by default
   */
  readonly inPlace?: boolean
}
