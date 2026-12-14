import type { ShardPeer } from '../peer/index.ts'

/**
 * What a shard tells a discovery source as it joins
 */
export type ShardSelf = {
  /**
   * Requested shard id, or null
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
