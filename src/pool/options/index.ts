import type { Bootstrap, ConnectOptions } from '../../bootstrap/client/index.ts'
import type { Channel } from '../../channel/index.ts'

/**
 * Settings for an outbound channel pool
 */
export type ChannelPoolOptions = {
  /**
   * Client bootstrap used to open new connections
   */
  readonly bootstrap: Bootstrap

  /**
   * Target TCP or Unix address
   */
  readonly address: ConnectOptions

  /**
   * Minimum connections to retain and warm, 0 by default
   */
  readonly min?: number

  /**
   * Maximum concurrent connections allowed
   */
  readonly max: number

  /**
   * Maximum queued waiters allowed, 1024 by default and 0 for unlimited
   */
  readonly maxWaiters?: number

  /**
   * Default milliseconds a waiter can wait, 5000 by default and 0 for none
   */
  readonly acquireTimeout?: number

  /**
   * Milliseconds an idle connection above min stays open, 60000 by default and 0 for none
   */
  readonly idleTimeout?: number

  /**
   * Checks whether a channel is fit for reuse
   */
  readonly healthCheck?: (channel: Channel) => boolean
}
