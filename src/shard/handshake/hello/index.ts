/**
 * What the listener read from a hello
 */
export type LinkHello = {
  /**
   * The dialler's nonce
   */
  readonly dialled: Uint8Array

  /**
   * Version both sides agreed on
   */
  readonly version: number

  /**
   * How the dialler serialises values, 0 if it didn't say
   */
  readonly format: number
}
