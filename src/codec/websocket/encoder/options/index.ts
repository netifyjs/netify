/**
 * Settings for WebSocketFrameEncoder
 */
export type WebSocketEncoderOptions = {
  /**
   * True on clients, which have to mask every frame
   */
  readonly maskPayload: boolean
}
