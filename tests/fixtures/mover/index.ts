import { type SlotMover, SlotTable } from '../../../src/shard/index.ts'

/**
 * Keeps a few keys per slot, like rooms in a zone
 * @class
 */
export class KeyMover implements SlotMover {
  /**
   * Keys in each held slot
   */
  public readonly slots: Map<number, string[]>

  /**
   * Slots packed and waiting to hear how the move went
   */
  public readonly frozen: Set<number>

  /**
   * Slots thrown away
   */
  public readonly dropped: number[]

  /**
   * Whether every offer gets turned down
   */
  public refusing: boolean

  /**
   * Slots below this refuse to be packed
   */
  public stuckBelow: number

  /**
   * Slots too busy to be packed yet
   */
  public readonly busy: Set<number>

  /**
   * Runs after a slot arrives, or null
   */
  public onUnpack: (() => void) | null

  /**
   * Times each slot was packed
   */
  public readonly packs: Map<number, number>

  /**
   * Starts empty
   */
  public constructor() {
    this.slots = new Map<number, string[]>()
    this.frozen = new Set<number>()
    this.dropped = []
    this.refusing = false
    this.stuckBelow = 0
    this.busy = new Set<number>()
    this.onUnpack = null
    this.packs = new Map<number, number>()
  }

  /**
   * Freezes a slot and packs its keys, or null
   * @param slot the slot
   */
  public pack(slot: number): Uint8Array | null {
    if (this.busy.has(slot)) return null
    if (slot < this.stuckBelow) throw new Error('Slot is stuck')

    this.frozen.add(slot)
    this.packs.set(slot, (this.packs.get(slot) ?? 0) + 1)
    return new TextEncoder().encode(JSON.stringify(this.slots.get(slot) ?? []))
  }

  /**
   * Takes keys over
   * @param slot the slot
   * @param bytes packed keys
   */
  public unpack(slot: number, bytes: Uint8Array): void {
    if (this.refusing) throw new Error('Slot is refused')

    this.slots.set(
      slot,
      JSON.parse(new TextDecoder().decode(bytes)) as string[],
    )
    this.onUnpack?.()
  }

  /**
   * Forgets a slot that moved
   * @param slot the slot
   */
  public release(slot: number): void {
    this.frozen.delete(slot)
    this.slots.delete(slot)
  }

  /**
   * Thaws a slot that came back
   * @param slot the slot
   */
  public restore(slot: number): void {
    this.frozen.delete(slot)
  }

  /**
   * Throws a slot away
   * @param slot the slot
   */
  public drop(slot: number): void {
    this.frozen.delete(slot)
    this.slots.delete(slot)
    this.dropped.push(slot)
  }

  /**
   * Keys in a slot
   * @param slot the slot
   */
  public weight(slot: number): number {
    return this.slots.get(slot)?.length ?? 0
  }

  /**
   * Adds a key to the slot it falls in
   * @param key the key
   */
  public add(key: string): void {
    const slot = SlotTable.slotOf(key)
    this.slots.set(slot, [...(this.slots.get(slot) ?? []), key])
  }
}
