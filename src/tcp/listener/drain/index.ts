/**
 * Settings for ServerChannel.drain
 */
export type DrainOptions = {
  /**
   * Milliseconds to wait for open connections before closing them, 5000 by default
   */
  readonly timeout?: number

  /**
   * Cancels the wait early and closes remaining connections
   */
  readonly signal?: AbortSignal
}
