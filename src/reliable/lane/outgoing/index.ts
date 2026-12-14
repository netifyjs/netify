/**
 * A message, or one fragment of one, on its way out
 */
export type Outgoing = {
  /**
   * Which lane it's on
   */
  readonly lane: number

  /**
   * Its id on that lane
   */
  readonly id: number

  /**
   * Fragment position
   */
  readonly index: number

  /**
   * Fragments in the whole message
   */
  readonly count: number

  /**
   * The bytes
   */
  readonly payload: Uint8Array

  /**
   * Last send timestamp, minus infinity before the first send
   */
  lastSent: number

  /**
   * How many times it's been sent
   */
  sends: number

  /**
   * Whether a packet carrying it was acked
   */
  acked: boolean
}
