/**
 * Counts since the link opened
 */
export type ShardLinkStats = {
  /**
   * Messages sent to other shards
   */
  readonly sent: number

  /**
   * Messages that came in from other shards
   */
  readonly received: number

  /**
   * Requests made
   */
  readonly requests: number

  /**
   * Requests that failed or timed out
   */
  readonly failures: number

  /**
   * Connections made to other shards
   */
  readonly connects: number

  /**
   * Connections to other shards that were lost
   */
  readonly drops: number

  /**
   * Sends dropped for a slow or unreachable shard
   */
  readonly shed: number

  /**
   * Incoming connections turned away
   */
  readonly refused: number

  /**
   * Players handed off
   */
  readonly handoffs: number

  /**
   * Handed off players who arrived
   */
  readonly claimed: number

  /**
   * Handed off players taken back
   */
  readonly recalled: number

  /**
   * Handed off players nobody claimed in time
   */
  readonly expired: number

  /**
   * Handed off players still here
   */
  readonly departing: number
}
