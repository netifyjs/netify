/**
 * Per-call overrides for ShardRouter.ask
 */
export type ShardRouteOptions = {
  /**
   * Request timeout in milliseconds
   */
  readonly timeout?: number

  /**
   * Retry attempts after a moved reply
   */
  readonly retries?: number
}
