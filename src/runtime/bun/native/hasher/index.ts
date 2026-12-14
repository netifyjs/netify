/**
 * Structural shape of Bun.CryptoHasher
 */
export type NativeBunCryptoHasher = {
  /**
   * Feeds bytes or text into the hash
   * @param input string or bytes to hash
   */
  update(input: string | Uint8Array): NativeBunCryptoHasher

  /**
   * Produces a digest in the chosen encoding or target buffer
   * @param encoding output encoding or destination buffer
   */
  digest(encoding?: 'base64' | 'hex' | Uint8Array): string | Uint8Array
}
