/**
 * One slot the balancer wants moved
 */
export type SlotShift = {
  /**
   * The slot
   */
  readonly slot: number

  /**
   * Where it should go
   */
  readonly to: number
}
