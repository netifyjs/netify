/**
 * One slot inside a move
 */
export type SlotParcel = {
  /**
   * The slot
   */
  readonly slot: number

  /**
   * How many times it will have changed hands
   */
  readonly stamp: number

  /**
   * Everything in the slot
   */
  readonly bytes: Uint8Array
}
