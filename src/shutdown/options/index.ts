/**
 * Settings for graceful process shutdown
 */
export type ShutdownOptions = {
  /**
   * Milliseconds budgeted across all draining targets, 5000 by default
   */
  readonly timeout?: number

  /**
   * Process signals that trigger shutdown, SIGINT and SIGTERM by default
   */
  readonly signals?: readonly NodeJS.Signals[]

  /**
   * Receives errors thrown while draining or closing a target
   */
  readonly onError?: (error: unknown) => void

  /**
   * Calls process.exit once every target has finished, false by default
   */
  readonly exit?: boolean
}
