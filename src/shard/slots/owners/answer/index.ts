/**
 * Which slots of a move a shard took
 */
export type SlotAnswer = {
  /**
   * One flag per slot, or null if the move never arrived
   */
  readonly taken: readonly boolean[] | null

  /**
   * The process that answered
   */
  readonly process: string

  /**
   * Whether a missing move surely never arrived, missing on older versions
   */
  readonly sure?: boolean
}
