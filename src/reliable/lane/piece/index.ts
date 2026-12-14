/**
 * A fragment waiting on the rest
 */
export type LanePiece = {
  /**
   * Position in its message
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
}
