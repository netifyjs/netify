import { Runtime } from '../../../runtime/index.ts'

/**
 * Where every slot lives and where it ought to live
 * @class
 */
export class SlotTable {
  /**
   * Number of slots
   */
  public static readonly size: number = 4096

  /**
   * Marks a slot with no known shard
   */
  public static readonly nobody: number = 0xffff

  /**
   * Best known holder of each slot
   */
  public readonly owners: Uint16Array

  /**
   * How many times each slot has changed hands
   */
  public readonly stamps: Uint32Array

  /**
   * Where each slot ought to live
   */
  public readonly targets: Uint16Array

  /**
   * Starts with nothing known
   */
  public constructor() {
    this.owners = new Uint16Array(SlotTable.size).fill(SlotTable.nobody)
    this.stamps = new Uint32Array(SlotTable.size)
    this.targets = new Uint16Array(SlotTable.size).fill(SlotTable.nobody)
  }

  /**
   * The slot a key falls in, the same on every process
   * @param key a zone, room or player
   */
  public static slotOf(key: string | number): number {
    if (typeof key === 'number' && Number.isSafeInteger(key)) {
      return ((key % SlotTable.size) + SlotTable.size) % SlotTable.size
    }

    return Runtime.current.xxHash32(String(key)) % SlotTable.size
  }

  /**
   * Whether a number names a slot
   * @param slot what came in
   */
  public static isSlot(slot: unknown): slot is number {
    return (
      Number.isInteger(slot) &&
      Number(slot) >= 0 &&
      Number(slot) < SlotTable.size
    )
  }

  /**
   * Works out where every slot ought to live
   * @param members every shard in order
   * @param overrides slots the balancer sent elsewhere
   * @param draining shards on their way out
   */
  public retarget(
    members: readonly number[],
    overrides: ReadonlyMap<number, number>,
    draining: ReadonlySet<number>,
  ): void {
    const staying = members.filter(
      (shard: number): boolean => !draining.has(shard),
    )
    const pool = staying.length > 0 ? staying : members
    const live = new Set<number>(pool)

    for (let slot = 0; slot < SlotTable.size; slot++) {
      const override = overrides.get(slot)
      this.targets[slot] =
        override !== undefined && live.has(override)
          ? override
          : SlotTable.highest(slot, pool)
    }
  }

  /**
   * Where a slot would go without the balancer
   * @param slot the slot
   * @param pool shards that can take it, in order
   */
  public static highest(slot: number, pool: readonly number[]): number {
    let best = SlotTable.nobody
    let top = -1
    for (const shard of pool) {
      const score = SlotTable.score(slot, shard)
      if (score > top) {
        top = score
        best = shard
      }
    }

    return best
  }

  /**
   * Takes news of a slot's holder if it's newer, true if it was
   * @param slot the slot
   * @param owner who holds it
   * @param stamp how many times it had changed hands
   */
  public learn(slot: number, owner: number, stamp: number): boolean {
    const known = this.stamps[slot] ?? 0
    if (stamp < known) return false
    if (stamp === known && this.owners[slot] !== SlotTable.nobody) return false

    this.owners[slot] = owner
    this.stamps[slot] = stamp
    return true
  }

  /**
   * A shard's rendezvous score for a slot
   * @param slot the slot
   * @param shard the shard
   */
  private static score(slot: number, shard: number): number {
    let hash =
      Math.imul(slot ^ 0x9e3779b9, 0x85ebca6b) ^
      Math.imul(shard + 0x632be5ab, 0xc2b2ae35)
    hash ^= hash >>> 16
    hash = Math.imul(hash, 0x85ebca6b)
    hash ^= hash >>> 13
    hash = Math.imul(hash, 0xc2b2ae35)
    hash ^= hash >>> 16

    return hash >>> 0
  }
}
