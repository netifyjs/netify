/**
 * How much a channel may hold before it pushes back
 */
export type OutboundLimits = {
  /**
   * Waiting bytes that make the channel unwritable
   */
  readonly highWaterMark: number

  /**
   * Waiting bytes that make it writable again
   */
  readonly lowWaterMark: number

  /**
   * Waiting bytes past which writes are refused
   */
  readonly maxPendingBytes: number

  /**
   * Milliseconds a flush waits for more writes, or zero
   */
  readonly flushDelay: number
}
