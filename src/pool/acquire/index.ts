/**
 * Per-call settings for ChannelPool.acquire
 */
export type PoolAcquireOptions = {
  /**
   * Milliseconds to wait before timing out, 0 for none
   */
  readonly timeout?: number

  /**
   * Cancels the acquire if aborted
   */
  readonly signal?: AbortSignal
}
