import type { LinkCipher } from '../../cipher/index.ts'

/**
 * What a finished handshake settled
 */
export type LinkAgreement = {
  /**
   * Link protocol both sides speak
   */
  readonly version: number

  /**
   * Seals frames, or null
   */
  readonly cipher: LinkCipher | null
}
