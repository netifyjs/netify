import type { KeyPair } from '../../cipher/index.ts'

/**
 * Encryption settings with keys filled in
 */
export type ResolvedEncryption = {
  /**
   * Local key pair
   */
  readonly keyPair: KeyPair

  /**
   * Expected server key, or null
   */
  readonly serverPublicKey: Uint8Array | null
}
