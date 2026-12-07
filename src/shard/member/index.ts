/**
 * Where a shard listens for other shards, over TCP or a Unix socket
 */
export type ShardPeer =
  | {
      /**
       * Host name or IP
       */
      readonly hostname: string

      /**
       * Port
       */
      readonly port: number
    }
  | {
      /**
       * Socket path
       */
      readonly unix: string
    }

/**
 * One shard as a discovery source lists it
 */
export type ShardMember = {
  /**
   * Its id
   */
  readonly id: number

  /**
   * Where it listens
   */
  readonly address: ShardPeer

  /**
   * The process holding the id, or null if the source doesn't know
   */
  readonly instance: string | null
}

/**
 * What a shard tells a discovery source as it joins
 */
export type ShardSelf = {
  /**
   * The id it wants, or null for any free one
   */
  readonly id: number | null

  /**
   * Where other shards reach it
   */
  readonly address: ShardPeer

  /**
   * Names this process
   */
  readonly instance: string

  /**
   * Ids run from 0 up to this
   */
  readonly limit: number
}

/**
 * Finds the shards of a cluster as they come and go
 */
export type Discovery = {
  /**
   * Milliseconds a shard keeps its place without confirming it
   */
  readonly lease: number

  /**
   * Milliseconds a shard dropped from the list may still serve
   */
  readonly grace: number

  /**
   * Takes a place for this shard and gives its id
   * @param self id, address and process
   */
  join(self: ShardSelf): Promise<number>

  /**
   * Every shard in the cluster right now
   */
  members(): Promise<readonly ShardMember[]>

  /**
   * Clock time from performance.now this shard may keep serving until
   */
  safeUntil(): number

  /**
   * Gives the place up
   */
  leave(): Promise<void>
}
