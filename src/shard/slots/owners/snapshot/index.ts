/**
 * What a shard knows about where slots live
 */
export type SlotSnapshot = {
  /**
   * Best known holder of each slot
   */
  readonly owners: Uint16Array

  /**
   * Hand changes of each slot
   */
  readonly stamps: Uint32Array

  /**
   * Slot and shard pairs the balancer chose
   */
  readonly overrides: readonly number[]

  /**
   * Shards on their way out
   */
  readonly draining: readonly number[]
}
