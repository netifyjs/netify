/**
 * How many shards and where they listen
 */
export type ShardMapOptions = {
  /**
   * Number of shards
   */
  readonly count: number

  /**
   * Port of shard 0, each next shard is one higher
   */
  readonly port?: number
}
