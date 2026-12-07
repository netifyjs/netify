/**
 * Weight of each busy slot one shard holds
 */
export type SlotLoad = ReadonlyMap<number, number>

/**
 * One slot the balancer wants moved
 */
export type SlotShift = {
  /**
   * The slot
   */
  readonly slot: number

  /**
   * Where it should go
   */
  readonly to: number
}

/**
 * Settings for SlotBalancer
 */
export type SlotBalancerOptions = {
  /**
   * Share of the mean load a shard may sit above it, 0.2 by default
   */
  readonly tolerance?: number

  /**
   * Smallest gap in load worth a move, 8 by default
   */
  readonly floor?: number
}

/**
 * Picks the slot that best evens out load between the busiest and quietest shard
 * @class
 */
export class SlotBalancer {
  /**
   * Share of the mean load a shard may sit above it
   */
  private readonly tolerance: number

  /**
   * Smallest gap in load worth a move
   */
  private readonly floor: number

  /**
   * @param options tolerance and floor
   */
  public constructor(options: SlotBalancerOptions = {}) {
    const tolerance = options.tolerance ?? 0.2
    const floor = options.floor ?? 8
    if (!Number.isFinite(tolerance) || tolerance < 0) {
      throw new RangeError('Tolerance is invalid')
    }

    if (!Number.isFinite(floor) || floor < 0) {
      throw new RangeError('Floor is invalid')
    }

    this.tolerance = tolerance
    this.floor = floor
  }

  /**
   * The next slot to move, or null if the shards are even enough
   * @param loads busy slots of every shard
   */
  public pick(loads: ReadonlyMap<number, SlotLoad>): SlotShift | null {
    if (loads.size < 2) return null

    let hot = -1
    let cold = -1
    let highest = -Infinity
    let lowest = Infinity
    let sum = 0
    for (const [shard, load] of loads) {
      const total = SlotBalancer.total(load)
      sum += total
      if (total > highest || (total === highest && shard < hot)) {
        highest = total
        hot = shard
      }

      if (total < lowest || (total === lowest && shard < cold)) {
        lowest = total
        cold = shard
      }
    }

    const gap = highest - lowest
    const mean = sum / loads.size
    if (hot === cold || gap <= Math.max(this.floor, this.tolerance * mean)) {
      return null
    }

    const slot = SlotBalancer.fitting(loads.get(hot), gap / 2)
    return slot === null ? null : { slot, to: cold }
  }

  /**
   * Up to a number of moves that even the shards out, each picked after the last
   * @param loads busy slots of every shard
   * @param limit most moves to plan
   */
  public plan(
    loads: ReadonlyMap<number, SlotLoad>,
    limit: number,
  ): SlotShift[] {
    const working = new Map<number, Map<number, number>>()
    for (const [shard, load] of loads) working.set(shard, new Map(load))

    const shifts: SlotShift[] = []
    while (shifts.length < limit) {
      const shift = this.pick(working)
      if (shift === null) break

      const from = [...working].find(
        ([, load]: [number, Map<number, number>]): boolean =>
          load.has(shift.slot),
      )
      const weight = from?.[1].get(shift.slot) ?? 0
      from?.[1].delete(shift.slot)
      working.get(shift.to)?.set(shift.slot, weight)
      shifts.push(shift)
    }

    return shifts
  }

  /**
   * Total weight of one shard
   * @param load its busy slots
   */
  private static total(load: SlotLoad): number {
    let total = 0
    for (const weight of load.values()) total += weight

    return total
  }

  /**
   * Heaviest slot no heavier than a limit, or null
   * @param load the busy shard's slots
   * @param limit most weight worth moving
   */
  private static fitting(
    load: SlotLoad | undefined,
    limit: number,
  ): number | null {
    let best: number | null = null
    let heaviest = 0
    for (const [slot, weight] of load ?? []) {
      if (weight <= limit && weight > heaviest) {
        heaviest = weight
        best = slot
      }
    }

    return best
  }
}
