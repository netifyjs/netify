import type { Logger } from '../../../../logger/index.ts'
import type { ShardLink } from '../../../link/index.ts'
import type { SlotMover } from '../../mover/index.ts'
import { SlotTable } from '../../table/index.ts'
import type { SlotSnapshot } from '../snapshot/index.ts'
import type { ShardSlotsStats } from '../stats/index.ts'
import type { SlotTally } from '../tally/index.ts'

/**
 * Holds slot ownership state, gossip reconciliation and balancer overrides
 * @class
 */
export class SlotState {
  /**
   * Link between the shards
   */
  public readonly link: ShardLink

  /**
   * Packs and unpacks what lives in a slot
   */
  public readonly mover: SlotMover

  /**
   * Where slots live and ought to live
   */
  public readonly table: SlotTable

  /**
   * Hears about moves that failed
   */
  public readonly logger: Logger

  /**
   * 0 for elsewhere, 1 for held, 2 for frozen on the way out
   */
  public readonly held: Uint8Array

  /**
   * Slots moving out, by the shard they're going to
   */
  public readonly moving: Map<number, number>

  /**
   * Slots the balancer sent away from their usual shard
   */
  public readonly overrides: Map<number, number>

  /**
   * Shards on their way out
   */
  public readonly draining: Set<number>

  /**
   * Running totals
   */
  public readonly tally: SlotTally

  /**
   * Slots held or frozen
   */
  public count: number

  /**
   * Whether some held slot may need to move
   */
  public unsettled: boolean

  /**
   * Set by close or a fence
   */
  public stopped: boolean

  /**
   * Topic prefix
   */
  private readonly prefix: string

  /**
   * @param link link between the shards
   * @param name slot group name
   * @param mover packs and unpacks what lives in a slot
   * @param logger hears about failed moves
   */
  public constructor(
    link: ShardLink,
    name: string,
    mover: SlotMover,
    logger: Logger,
  ) {
    this.link = link
    this.mover = mover
    this.table = new SlotTable()
    this.logger = logger
    this.prefix = `netify:slots:${name}`
    this.held = new Uint8Array(SlotTable.size)
    this.count = 0
    this.moving = new Map<number, number>()
    this.overrides = new Map<number, number>()
    this.draining = new Set<number>()
    this.tally = { sent: 0, received: 0, adopted: 0, refused: 0, dropped: 0 }
    this.unsettled = false
    this.stopped = false
  }

  /**
   * Full topic name
   * @param name the short name
   */
  public topic(name: string): string {
    return `${this.prefix}:${name}`
  }

  /**
   * Members other than this shard
   */
  public others(): number[] {
    return this.link.members.filter(
      (shard: number): boolean => shard !== this.link.id,
    )
  }

  /**
   * The shard serving a slot, or null
   * @param slot the slot
   */
  public ownerOfSlot(slot: number): number | null {
    if (this.held[slot] !== 0) return this.link.id

    const owner = this.table.owners[slot] ?? SlotTable.nobody
    if (owner === SlotTable.nobody || owner === this.link.id) return null

    return this.link.has(owner) ? owner : null
  }

  /**
   * Whether this shard serves a slot, frozen included
   * @param slot the slot
   */
  public holds(slot: number): boolean {
    return this.held[slot] !== 0
  }

  /**
   * Whether this shard is serving a slot right now, frozen ones not included
   * @param slot the slot
   */
  public serves(slot: number): boolean {
    return this.held[slot] === 1
  }

  /**
   * Counts since the slots opened
   */
  public stats(): ShardSlotsStats {
    return { ...this.tally, held: this.count, moving: this.moving.size }
  }

  /**
   * Recomputes where slots ought to live
   */
  public retarget(): void {
    this.table.retarget(this.link.members, this.overrides, this.draining)
    this.unsettled = true
  }

  /**
   * Forgets draining and override entries for a shard that left
   * @param shard the shard that left
   */
  public dropShard(shard: number): void {
    this.draining.delete(shard)
    for (const [slot, to] of [...this.overrides]) {
      if (to === shard) this.overrides.delete(slot)
    }
  }

  /**
   * Marks a slot as frozen for an outbound transfer and returns its next stamp
   * @param slot the slot
   */
  public freeze(slot: number): number {
    this.held[slot] = 2
    return (this.table.stamps[slot] ?? 0) + 1
  }

  /**
   * Restores a frozen slot after the peer refused it
   * @param slot the slot
   */
  public restore(slot: number): void {
    this.tally.refused += 1
    this.held[slot] = 1
    this.mover.restore(slot)
  }

  /**
   * Drops a frozen slot whose transfer outcome was lost
   * @param slot the slot
   * @param stamp hand change count
   */
  public dropMoved(slot: number, stamp: number): void {
    this.held[slot] = 0
    this.count -= 1
    this.table.stamps[slot] = stamp
    this.tally.dropped += 1
    this.table.owners[slot] = SlotTable.nobody
    this.mover.drop(slot)
  }

  /**
   * Releases a frozen slot after the peer confirmed adoption
   * @param slot the slot
   * @param stamp hand change count
   * @param to shard that took the slot
   */
  public releaseMoved(slot: number, stamp: number, to: number): void {
    this.held[slot] = 0
    this.count -= 1
    this.table.stamps[slot] = stamp
    this.tally.sent += 1
    this.table.owners[slot] = to
    this.mover.release(slot, to)
  }

  /**
   * Records a slot adopted from another shard's transfer
   * @param slot the slot
   * @param stamp incoming hand change count
   */
  public receive(slot: number, stamp: number): void {
    this.keep(slot)
    this.table.owners[slot] = this.link.id
    this.table.stamps[slot] = Math.max(stamp, this.table.stamps[slot] ?? 0)
    this.tally.received += 1
  }

  /**
   * Records a free slot adopted after a survey and returns its new stamp
   * @param slot the slot
   */
  public adoptFree(slot: number): number {
    const stamp = (this.table.stamps[slot] ?? 0) + 1
    this.keep(slot)
    this.table.owners[slot] = this.link.id
    this.table.stamps[slot] = stamp
    this.tally.adopted += 1
    return stamp
  }

  /**
   * Tells every shard who holds some slots now
   * @param triples slot, holder and stamp, repeated
   */
  public announce(triples: readonly number[]): void {
    if (this.link.members.length > 1) {
      this.link.broadcast(this.topic('owner'), triples)
    }
  }

  /**
   * Takes news of slot holders, settling a slot two shards think they hold
   * @param data slot, holder and stamp, repeated
   * @param from the shard that sent it
   */
  public hear(data: unknown, from: number): void {
    if (!Array.isArray(data)) return

    for (let index = 0; index + 2 < data.length; index += 3) {
      const slot: unknown = data[index]
      const owner: unknown = data[index + 1]
      const stamp: unknown = data[index + 2]
      if (!SlotTable.isSlot(slot) || typeof owner !== 'number') continue
      if (typeof stamp !== 'number' || owner !== from) continue

      if (this.held[slot] === 2) continue
      if (this.held[slot] === 1 && owner !== this.link.id) {
        if (this.clash(slot, owner, stamp)) {
          this.announce([slot, this.link.id, this.table.stamps[slot] ?? 0])
        }

        continue
      }

      this.table.learn(slot, owner, stamp)
    }
  }

  /**
   * What this shard knows about where slots live
   */
  public snapshot(): SlotSnapshot {
    const overrides: number[] = []
    for (const [slot, to] of this.overrides) overrides.push(slot, to)

    return {
      owners: this.table.owners,
      stamps: this.table.stamps,
      overrides,
      draining: [...this.draining],
    }
  }

  /**
   * Merges a table snapshot fetched from another shard
   * @param snapshot owners, stamps, overrides and draining shards
   */
  public applySnapshot(snapshot: SlotSnapshot): void {
    const { owners, stamps, overrides, draining } = snapshot
    if (owners instanceof Uint16Array && owners.length === SlotTable.size) {
      for (let slot = 0; slot < SlotTable.size; slot++) {
        this.table.learn(slot, owners[slot] ?? 0, stamps[slot] ?? 0)
      }
    }

    this.steer(overrides)
    for (const shard of draining) {
      if (this.link.has(shard)) this.draining.add(shard)
    }

    this.retarget()
  }

  /**
   * Applies the balancer's choices
   * @param data slot and shard pairs, nobody to clear
   */
  public steer(data: unknown): void {
    if (!Array.isArray(data)) return

    for (let index = 0; index + 1 < data.length; index += 2) {
      const slot: unknown = data[index]
      const to: unknown = data[index + 1]
      if (!SlotTable.isSlot(slot) || typeof to !== 'number') continue
      if (to !== SlotTable.nobody && !this.link.has(to)) continue

      if (to === SlotTable.nobody) this.overrides.delete(slot)
      else this.overrides.set(slot, to)
    }

    this.retarget()
  }

  /**
   * The shard that runs the balancer
   */
  public coordinator(): number {
    const members = this.link.members
    return (
      members.find((shard: number): boolean => !this.draining.has(shard)) ??
      this.link.id
    )
  }

  /**
   * Throws everything away after this shard lost its place
   */
  public fence(): void {
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (this.held[slot] === 0) continue

      this.held[slot] = 0
      this.tally.dropped += 1
      this.mover.drop(slot)
    }

    this.count = 0
  }

  /**
   * Marks a slot as held here
   * @param slot the slot
   */
  private keep(slot: number): void {
    this.held[slot] = 1
    this.count += 1
    this.unsettled = true
  }

  /**
   * Whether this shard keeps a slot another one holds too, dropping it if not
   * @param slot the slot
   * @param owner the other shard
   * @param stamp its hand changes
   */
  public clash(slot: number, owner: number, stamp: number): boolean {
    const mine = this.table.stamps[slot] ?? 0
    const keeps = mine > stamp || (mine === stamp && this.link.id < owner)
    this.logger.warn({ slot, owner, keeps }, 'Slot was held twice')
    if (keeps) return true

    this.held[slot] = 0
    this.count -= 1
    this.tally.dropped += 1
    this.table.owners[slot] = owner
    this.table.stamps[slot] = stamp
    this.mover.drop(slot)
    return false
  }
}
