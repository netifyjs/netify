import type { ShardLink } from '../../link/index.ts'
import type { ShardMap } from '../../map/index.ts'
import type { ShardSlots } from '../../slots/owners/index.ts'

/**
 * Settings for ShardRouter
 */
export type ShardRouterOptions = {
  /**
   * Inter-shard transport link
   */
  readonly link: ShardLink

  /**
   * Dynamic slot ownership table, mutually exclusive with shards
   */
  readonly slots?: ShardSlots

  /**
   * Static shard hash map, mutually exclusive with slots
   */
  readonly shards?: ShardMap

  /**
   * Prefix prepended to internal link topics, netify:route: by default
   */
  readonly topicPrefix?: string

  /**
   * Default retry attempts after a moved reply, 1 by default
   */
  readonly retries?: number

  /**
   * Milliseconds waited before retrying without a known target, 25 by default
   */
  readonly retryDelay?: number

  /**
   * Default request timeout in milliseconds
   */
  readonly timeout?: number
}
