/**
 * Settings for WebSocketFrameDecoder
 */
export type WebSocketDecoderOptions = {
  /**
   * True on servers, since clients have to mask every frame
   */
  readonly expectMaskedFrames: boolean

  /**
   * Payloads over this many bytes close with 1009, 64 KiB by default
   */
  readonly maxFramePayloadLength?: number

  /**
   * Cumulative bytes allowed across fragmented messages, 16x frame cap by default
   */
  readonly maxMessagePayloadLength?: number

  /**
   * Maximum fragments in one message, 1024 by default, 0 for unlimited
   */
  readonly maxFragments?: number

  /**
   * Unmask and slice frames in the read buffer, on by default
   */
  readonly inPlace?: boolean
}
