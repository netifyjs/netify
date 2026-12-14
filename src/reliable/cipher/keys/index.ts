/**
 * Raw X25519 keys
 */
export type KeyPair = {
  /**
   * 32 byte public key, safe to hand out
   */
  readonly publicKey: Uint8Array

  /**
   * 32 byte private key, keep it secret
   */
  readonly privateKey: Uint8Array
}
