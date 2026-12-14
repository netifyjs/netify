/**
 * What the dialler read from a challenge
 */
export type LinkChallenge = {
  /**
   * The listener's nonce
   */
  readonly answered: Uint8Array

  /**
   * Version the listener picked
   */
  readonly version: number
}
