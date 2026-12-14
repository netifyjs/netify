import type { SlotParcel } from '../parcel/index.ts'

/**
 * What a move asks the new shard to take
 */
export type SlotOffer = {
  /**
   * Names this one move
   */
  readonly key: string

  /**
   * The slots in it
   */
  readonly parcels: readonly SlotParcel[]
}
