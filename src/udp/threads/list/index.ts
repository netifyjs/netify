import type { ByteBuf } from '../../../buffer/index.ts'

/**
 * Address the other thread gave a number
 */
export type ListedAddress = {
  /**
   * Local socket it goes through
   */
  readonly local: number

  /**
   * The address
   */
  readonly hostname: string
}

/**
 * Looks up addresses the other thread numbered
 * @class
 */
export class AddressList {
  /**
   * Address in each slot
   */
  private readonly entries: ListedAddress[]

  /**
   * Starts out empty
   */
  public constructor() {
    this.entries = []
  }

  /**
   * Notes an address
   * @param slot its slot
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  public add(slot: number, size: number, batch: ByteBuf): void {
    this.entries[slot] = {
      /**
       * Comes first
       */
      local: batch.readUint16(),
      /**
       * Fills the rest
       */
      hostname: batch.readString(size - 2),
    }
  }

  /**
   * Address behind a number, or null
   * @param number from AddressBook.number()
   */
  public get(number: number): ListedAddress | null {
    return this.entries[number >>> 16] ?? null
  }
}
