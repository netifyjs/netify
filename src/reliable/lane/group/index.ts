/**
 * A partly arrived unordered message
 */
export type UnorderedGroup = {
  /**
   * Fragments in the whole message
   */
  readonly count: number

  /**
   * Payloads by fragment position
   */
  readonly pieces: (Uint8Array | undefined)[]

  /**
   * How many have arrived
   */
  received: number

  /**
   * Bytes arrived so far
   */
  bytes: number

  /**
   * Memory accounted toward heldBytes
   */
  cost: number
}
