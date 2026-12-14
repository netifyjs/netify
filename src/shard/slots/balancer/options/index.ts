/**
 * Settings for SlotBalancer
 */
export type SlotBalancerOptions = {
  /**
   * Share of the mean load a shard may sit above it, 0.2 by default
   */
  readonly tolerance?: number

  /**
   * Smallest gap in load worth a move, 8 by default
   */
  readonly floor?: number
}
