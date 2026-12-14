/**
 * Snapshot of the event loop monitor state
 */
export type OverloadSnapshot = {
  /**
   * Whether the monitor is currently tripped
   */
  readonly overloaded: boolean

  /**
   * Smoothed event loop lag in milliseconds
   */
  readonly lagMs: number

  /**
   * Peak observed lag in milliseconds since start or resetPeak
   */
  readonly maxLagMs: number

  /**
   * Latest sampled heap usage in bytes
   */
  readonly heapBytes: number

  /**
   * Total samples recorded so far
   */
  readonly samples: number

  /**
   * Number of times overload has tripped
   */
  readonly trips: number
}
