import type { PacketAddress } from '../../packet/index.ts'

/**
 * Resized parallel arrays for the packet ring
 */
export type PacketRingGrowth = {
  /**
   * Expanded payload slots
   */
  readonly packets: Uint8Array[]

  /**
   * Expanded recipient slots
   */
  readonly recipients: (PacketAddress | null)[]

  /**
   * Expanded lent flags
   */
  readonly lent: boolean[]

  /**
   * Expanded ownership flags
   */
  readonly owned: boolean[]

  /**
   * Bitmask for the expanded ring capacity
   */
  readonly mask: number
}
