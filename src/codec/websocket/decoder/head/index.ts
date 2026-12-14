/**
 * Fields packed into the first two WebSocket header bytes
 */
export type FrameHead = {
  /**
   * The FIN bit
   */
  finalFragment: boolean

  /**
   * RSV1 to RSV3, which have to be zero without extensions
   */
  reserved: number

  /**
   * Low four bits of the first byte
   */
  opcode: number

  /**
   * The MASK bit
   */
  masked: boolean

  /**
   * Payload length, or 126 and 127 to point at a longer field
   */
  shortLength: number
}
