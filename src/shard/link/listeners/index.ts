import type { ShardClosed } from '../closed/index.ts'
import type { ShardFence } from '../fence/index.ts'
import type { ShardMembership } from '../membership/index.ts'
import type { ShardWatcher } from '../watcher/index.ts'

/**
 * Everything a link reports, with who hears it
 */
export type ShardEventMap = {
  /**
   * A shard joined the cluster
   */
  readonly join: ShardMembership

  /**
   * A shard left the cluster
   */
  readonly leave: ShardMembership

  /**
   * This shard lost its place and must stop serving
   */
  readonly fence: ShardFence

  /**
   * The link is closing
   */
  readonly close: ShardClosed

  /**
   * The connection to a shard dropped
   */
  readonly lost: ShardWatcher
}

/**
 * Listeners by event
 */
export type LinkListeners = {
  readonly [Name in keyof ShardEventMap]: Set<ShardEventMap[Name]>
}
