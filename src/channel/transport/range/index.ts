import type { Transport } from '../contract/index.ts'

/**
 * Transport guaranteed to expose writeRange
 */
export type RangeTransport = Transport & {
  /**
   * Sends part of an array without making a view of it
   * @param bytes the array
   * @param offset where to start
   * @param length how many bytes
   */
  writeRange(bytes: Uint8Array, offset: number, length: number): number
}
