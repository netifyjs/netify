import type { ShardLink } from '../../../src/shard/index.ts'
import type { SlotOffer } from '../../../src/shard/slots/owners/offer/index.ts'
import type { SlotParcel } from '../../../src/shard/slots/owners/parcel/index.ts'
import { Zones } from '../zones/index.ts'

/**
 * Stands in for a shard with zones that takes its time over every offer
 * @class
 */
export class SlowTaker {
  /**
   * Slots offered so far
   */
  public readonly offered: Set<number>

  /**
   * Answers waiting to go out
   */
  private readonly pending: ((taken: boolean) => void)[]

  /**
   * @param link answers on this one
   */
  public constructor(link: ShardLink) {
    this.offered = new Set<number>()
    this.pending = []
    link
      .handle(Zones.topic('claims'), (): number[] => [])
      .handle(Zones.topic('holds'), (): unknown => ({
        taken: null,
        process: link.process,
      }))
      .handle(Zones.topic('adopt'), (data: unknown): Promise<boolean[]> =>
        this.consider(data as SlotOffer),
      )
  }

  /**
   * Answers every offer so far
   * @param taken whether the slots are taken
   */
  public settle(taken: boolean): void {
    for (const answer of this.pending.splice(0)) answer(taken)
  }

  /**
   * Holds an offer back
   * @param offer the slots
   */
  private consider(offer: SlotOffer): Promise<boolean[]> {
    const answer = Promise.withResolvers<boolean[]>()
    offer.parcels.forEach((parcel: SlotParcel): void => {
      this.offered.add(parcel.slot)
    })
    this.pending.push((taken: boolean): void => {
      answer.resolve(offer.parcels.map((): boolean => taken))
    })
    return answer.promise
  }
}
