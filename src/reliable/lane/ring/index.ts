/**
 * Power-of-two ring sizing and widening helpers for lane buffers
 * @class
 */
export class LaneRing {
  /**
   * Shared helper instance
   */
  public static readonly shared: LaneRing = new LaneRing()

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Smallest power of two that holds a window
   * @param window ids that can be in flight at once
   */
  public size(window: number): number {
    let length = 1
    while (length < window) length *= 2

    return length
  }

  /**
   * Copy of a ring with room for an entry further ahead
   * @param ring the ring that ran out
   * @param base id its oldest entry can have
   * @param ahead how far past base the new entry sits
   */
  public widen<T>(
    ring: readonly (T | undefined)[],
    base: number,
    ahead: number,
  ): (T | undefined)[] {
    const wider = new Array<T | undefined>(this.size(ahead + 1)).fill(undefined)
    for (let offset = 0; offset < ring.length; offset++) {
      const id = (base + offset) & 0xffff
      wider[id & (wider.length - 1)] = ring[id & (ring.length - 1)]
    }

    return wider
  }
}
