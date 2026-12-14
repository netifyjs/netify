import type { ShardMember } from '../member/index.ts'
import type { ShardSelf } from '../self/index.ts'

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
   * Clock deadline from performance.now for serving
   */
  safeUntil(): number

  /**
   * Gives the place up
   */
  leave(): Promise<void>
}
