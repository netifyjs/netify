/**
 * Running totals for slot transfers and adoptions
 */
export type SlotTally = {
  /**
   * Slots that moved out
   */
  sent: number

  /**
   * Slots that moved in
   */
  received: number

  /**
   * Free slots taken
   */
  adopted: number

  /**
   * Moves the other shard turned down
   */
  refused: number

  /**
   * Slots thrown away
   */
  dropped: number
}
