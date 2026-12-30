import { ThreadKind } from '../../../threads/kind/index.ts'
import type { ThreadOutbox } from '../../../threads/outbox/index.ts'

/**
 * Numbers addresses so records don't have to spell them out
 * @class
 */
export class AddressBook {
  /**
   * Most addresses it knows at once
   */
  private static readonly size: number = 65_536

  /**
   * Records for the other thread
   */
  private readonly outbox: ThreadOutbox

  /**
   * Slot of each address, by local socket
   */
  private readonly slots: Map<string, number>[]

  /**
   * What gives each slot back
   */
  private readonly owners: ({
    /**
     * Local socket it was seen on
     */
    readonly local: number

    /**
     * The address
     */
    readonly hostname: string
  } | null)[]

  /**
   * Slot for the next new address
   */
  private next: number

  /**
   * @param outbox records for the other thread
   */
  public constructor(outbox: ThreadOutbox) {
    this.outbox = outbox
    this.slots = []
    this.owners = []
    this.next = 0
  }

  /**
   * Number for an address and port, telling the other thread if it's new
   * @param local local socket it goes through
   * @param hostname the address
   * @param port the port
   */
  public number(local: number, hostname: string, port: number): number {
    if (port >>> 16 !== 0) throw new RangeError('Port is out of range')

    const slot = this.slots[local]?.get(hostname) ?? this.add(local, hostname)
    return slot * 65_536 + port
  }

  /**
   * Gives an address a slot, reusing the oldest one if they're all taken
   * @param local local socket it goes through
   * @param hostname the address
   */
  private add(local: number, hostname: string): number {
    const slot = this.next
    const previous = this.owners[slot] ?? null
    if (previous !== null) {
      this.slots[previous.local]?.delete(previous.hostname)
    }

    this.next = (slot + 1) % AddressBook.size
    this.owners[slot] = { local, hostname }

    const known = (this.slots[local] ??= new Map<string, number>())
    known.set(hostname, slot)

    this.outbox
      .begin(ThreadKind.address, slot)
      .writeUint16(local)
      .writeString(hostname)
    this.outbox.commit()
    return slot
  }
}
