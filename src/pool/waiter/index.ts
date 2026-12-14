import type { Channel } from '../../channel/index.ts'

/**
 * Queued caller waiting for a channel
 */
export type PoolWaiter = {
  /**
   * Resolves with a channel or rejects on failure
   */
  readonly deferred: PromiseWithResolvers<Channel>

  /**
   * Monotonic expiry timestamp in milliseconds, or Infinity
   */
  readonly deadline: number

  /**
   * Optional cancellation signal, or null
   */
  readonly signal: AbortSignal | null

  /**
   * Attached abort listener, or null
   */
  onAbort: (() => void) | null

  /**
   * Whether the waiter has already settled
   */
  settled: boolean
}
