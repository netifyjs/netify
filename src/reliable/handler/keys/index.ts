import type { KeyExchange } from '../../cipher/index.ts'

/**
 * Encryption settings with keys filled in
 */
export type ResolvedEncryption = {
  /**
   * Local keys, ready for sessions
   */
  readonly exchange: KeyExchange

  /**
   * Expected server key, or null
   */
  readonly serverPublicKey: Uint8Array | null
}
