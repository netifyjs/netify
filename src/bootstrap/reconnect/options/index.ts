/**
 * Exponential backoff settings, all optional
 */
export type ReconnectOptions = {
  /**
   * Wait before the first retry in ms, 100 by default
   */
  readonly initialDelay?: number

  /**
   * Cap on the wait in ms, 30 seconds by default
   */
  readonly maxDelay?: number

  /**
   * Multiplier per attempt, 2 doubles the wait each time
   */
  readonly factor?: number

  /**
   * Random spread either side of the delay, 0 to 1, 0.2 by default
   */
  readonly jitter?: number

  /**
   * Give up after this many failures in a row, never by default
   */
  readonly maxAttempts?: number
}
