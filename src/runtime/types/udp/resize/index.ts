/**
 * Actual kernel buffer size granted by the operating system
 */
export type RuntimeUdpBufferResize = {
  /**
   * Granted buffer size in bytes
   */
  readonly applied: number
}
