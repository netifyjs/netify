import type { ShardPeer } from '../peer/index.ts'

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
   * Process holding the id, or null
   */
  readonly instance: string | null
}
