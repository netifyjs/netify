/**
 * How a shard is connected to another one
 */
export type ShardConnection = {
  /**
   * The other shard
   */
  readonly shard: number

  /**
   * Where it listens
   */
  readonly address: string

  /**
   * Whether messages can go out right now
   */
  readonly isConnected: boolean

  /**
   * Dials that failed in a row
   */
  readonly failures: number

  /**
   * Bytes sent since it connected
   */
  readonly bytes: number

  /**
   * Bytes still waiting to go out
   */
  readonly pending: number
}
