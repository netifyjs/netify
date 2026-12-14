/**
 * Counts since the slots opened
 */
export type ShardSlotsStats = {
  /**
   * Slots held now
   */
  readonly held: number

  /**
   * Slots on their way out now
   */
  readonly moving: number

  /**
   * Slots that moved out
   */
  readonly sent: number

  /**
   * Slots that moved in
   */
  readonly received: number

  /**
   * Free slots taken
   */
  readonly adopted: number

  /**
   * Moves the other shard turned down
   */
  readonly refused: number

  /**
   * Slots thrown away
   */
  readonly dropped: number
}
