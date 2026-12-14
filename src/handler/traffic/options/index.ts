/**
 * Limits for a traffic shaping handler, 0 turns one off
 */
export type TrafficShapingOptions = {
  /**
   * Bytes read per second
   */
  readonly readLimit?: number

  /**
   * Bytes written per second
   */
  readonly writeLimit?: number

  /**
   * Longest a single read or write waits in milliseconds, 15000 by default
   */
  readonly maxDelay?: number
}
