import type { Transport } from '../contract/index.ts'

/**
 * Transport guaranteed to expose writeOwned
 */
export type OwnedTransport = Transport & {
  /**
   * Sends owned immutable bytes directly without copying
   * @param bytes immutable array to send
   */
  writeOwned(bytes: Uint8Array): number
}
