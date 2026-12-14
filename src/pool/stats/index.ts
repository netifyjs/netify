/**
 * Live counters for a channel pool
 */
export type ChannelPoolStats = {
  /**
   * Managed plus in-flight connecting channels
   */
  readonly total: number

  /**
   * Channels currently available for checkout
   */
  readonly idle: number

  /**
   * Channels currently checked out
   */
  readonly leased: number

  /**
   * Connections currently being established
   */
  readonly connecting: number

  /**
   * Callers currently waiting for a channel
   */
  readonly waiting: number

  /**
   * Total connections opened by the pool
   */
  readonly created: number

  /**
   * Total managed connections closed or discarded
   */
  readonly destroyed: number

  /**
   * Total acquire attempts that timed out
   */
  readonly timeouts: number
}
