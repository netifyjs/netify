import type { KeyPair } from '../../cipher/index.ts'

/**
 * Keys for an encrypted session
 */
export type EncryptionOptions = {
  /**
   * The server's fixed keys, or a fresh pair
   */
  readonly keyPair?: KeyPair

  /**
   * The key a client expects the server to have, stops anyone sitting in the middle
   */
  readonly serverPublicKey?: Uint8Array
}
