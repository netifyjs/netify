import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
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

/**
 * Cold resize and copy helpers for the datagram ring buffer
 * @class
 */
export class PacketRing {
  /**
   * Shared singleton instance
   */
  public static readonly shared: PacketRing = new PacketRing()

  /**
   * Starting ring capacity for queued packets
   */
  public static readonly initialCapacity: number = 16

  /**
   * Stands in for a packet that's gone
   */
  public static readonly gone: Uint8Array = new Uint8Array(0)

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Doubles the packet ring arrays and lays waiting entries out from slot zero
   * @param oldPackets current payload ring
   * @param oldRecipients current recipient ring
   * @param oldLent current lent flags
   * @param oldOwned current ownership flags
   * @param head ring index of the oldest waiting packet
   */
  public grow(
    oldPackets: Uint8Array[],
    oldRecipients: (PacketAddress | null)[],
    oldLent: boolean[],
    oldOwned: boolean[],
    head: number,
  ): PacketRingGrowth {
    const oldLength = oldPackets.length
    const nextLength =
      oldLength === 0 ? PacketRing.initialCapacity : oldLength * 2
    const packets = new Array<Uint8Array>(nextLength).fill(PacketRing.gone)
    const recipients = new Array<PacketAddress | null>(nextLength).fill(null)
    const lent = new Array<boolean>(nextLength).fill(false)
    const owned = new Array<boolean>(nextLength).fill(false)
    const tail = oldLength - head

    for (let index = 0; index < tail; index++) {
      packets[index] = oldPackets[head + index] ?? PacketRing.gone
      recipients[index] = oldRecipients[head + index] ?? null
      lent[index] = oldLent[head + index] ?? false
      owned[index] = oldOwned[head + index] ?? false
    }

    for (let index = 0; index < head; index++) {
      packets[tail + index] = oldPackets[index] ?? PacketRing.gone
      recipients[tail + index] = oldRecipients[index] ?? null
      lent[tail + index] = oldLent[index] ?? false
      owned[tail + index] = oldOwned[index] ?? false
    }

    return {
      /**
       * Expanded payload slots
       */
      packets,
      /**
       * Expanded recipient slots
       */
      recipients,
      /**
       * Expanded lent flags
       */
      lent,
      /**
       * Expanded ownership flags
       */
      owned,
      /**
       * Bitmask for the expanded ring capacity
       */
      mask: nextLength - 1,
    }
  }

  /**
   * Copies lent payloads still waiting
   * @param packets payload ring
   * @param lent lent flags
   * @param owned ownership flags
   * @param head ring index of the oldest waiting packet
   * @param count packets waiting in the ring
   * @param mask bitmask for wrapping ring indices
   */
  public keep(
    packets: Uint8Array[],
    lent: boolean[],
    owned: boolean[],
    head: number,
    count: number,
    mask: number,
  ): void {
    let slot = head
    for (let seen = 0; seen < count; seen++) {
      const bytes = packets[slot]
      if (lent[slot] === true && bytes !== undefined) {
        packets[slot] = RuntimeBytesHelper.copyOf(bytes)
        lent[slot] = false
        owned[slot] = true
      }

      slot = (slot + 1) & mask
    }
  }
}
