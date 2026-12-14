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
}
