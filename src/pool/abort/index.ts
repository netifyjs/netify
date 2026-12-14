/**
 * Cancellation handle for a single outbound dial
 */
export type DialAbort = {
  /**
   * Combined signal passed to bootstrap.connect
   */
  readonly signal: AbortSignal

  /**
   * Whether the dial timer fired
   */
  readonly isTimedOut: () => boolean

  /**
   * Clears the dial timer and abort listeners
   */
  readonly dispose: () => void
}
