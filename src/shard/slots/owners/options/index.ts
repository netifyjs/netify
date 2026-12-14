import type { Logger } from '../../../../logger/index.ts'
import type { ShardLink } from '../../../link/index.ts'
import type { SlotMover } from '../../mover/index.ts'

/**
 * Settings for ShardSlots
 */
export type ShardSlotsOptions = {
  /**
   * Link between the shards
   */
  readonly link: ShardLink

  /**
   * Names this set of slots, the same on every shard
   */
  readonly name: string

  /**
   * Packs and unpacks what lives in a slot
   */
  readonly mover: SlotMover

  /**
   * Whether busy slots move to quiet shards, true by default
   */
  readonly balance?: boolean

  /**
   * Share of the mean load a shard may sit above it, 0.2 by default
   */
  readonly tolerance?: number

  /**
   * Milliseconds the cluster must hold still before free slots are taken, 3000 with discovery
   */
  readonly settle?: number

  /**
   * Most moves out at once, 4 by default
   */
  readonly concurrency?: number

  /**
   * Milliseconds between load reports to the balancer, 2000 by default
   */
  readonly interval?: number

  /**
   * Hears about moves that failed, the console by default
   */
  readonly logger?: Logger
}
