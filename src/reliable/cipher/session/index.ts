/**
 * Keys for one end of a session
 */
export type SessionKeys = {
  /**
   * Encrypts outgoing packets
   */
  readonly send: Buffer

  /**
   * Decrypts incoming packets
   */
  readonly receive: Buffer
}
