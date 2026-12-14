import type { Outgoing } from '../outgoing/index.ts'

/**
 * Concrete outgoing message slot for monomorphic allocation
 * @class
 */
export class OutgoingSlot implements Outgoing {
  /**
   * Which lane it's on
   */
  public lane: number

  /**
   * Its id on that lane
   */
  public id: number

  /**
   * Fragment position
   */
  public index: number

  /**
   * Fragments in the whole message
   */
  public count: number

  /**
   * The bytes
   */
  public payload: Uint8Array

  /**
   * Last send timestamp, minus infinity before the first send
   */
  public lastSent: number

  /**
   * How many times it's been sent
   */
  public sends: number

  /**
   * Whether a packet carrying it was acked
   */
  public acked: boolean

  /**
   * Sets initial field values for one outgoing entry
   * @param lane which lane it's on
   * @param id its id on that lane
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload the bytes
   */
  public constructor(
    lane: number,
    id: number,
    index: number,
    count: number,
    payload: Uint8Array,
  ) {
    this.lane = lane
    this.id = id
    this.index = index
    this.count = count
    this.payload = payload
    this.lastSent = Number.NEGATIVE_INFINITY
    this.sends = 0
    this.acked = false
  }
}
