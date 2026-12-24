import type { Logger } from '../../../logger/index.ts'
import type { ShardLink } from '../../link/index.ts'
import type { SlotMover } from '../mover/index.ts'
import { SlotTable } from '../table/index.ts'
import type { ShardSlotsStats } from '../manager/index.ts'

/**
 * What a shard knows about where slots live
 */
export type SlotSnapshot = {
  /**
   * Best known holder of each slot
   */
  readonly owners: Uint16Array

  /**
   * Hand changes of each slot
   */
  readonly stamps: Uint32Array

  /**
   * Slot and shard pairs the balancer chose
   */
  readonly overrides: readonly number[]

  /**
   * Shards on their way out
   */
  readonly draining: readonly number[]

  /**
   * Whether this shard has read the others, missing on older versions
   */
  readonly ready?: boolean
}

/**
 * Running totals for slot transfers and adoptions
 */
export type SlotTally = {
  /**
   * Slots that moved out
   */
  sent: number

  /**
   * Slots that moved in
   */
  received: number

  /**
   * Free slots taken
   */
  adopted: number

  /**
   * Moves the other shard turned down
   */
  refused: number

  /**
   * Slots thrown away
   */
  dropped: number
}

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
   * Whoever waits for a slot to stop moving
   */
  private readonly thaws: Map<number, PromiseWithResolvers<undefined>>

  /**
   * Topic prefix
   */
  private readonly prefix: string

  /**
   * Hears about shards that couldn't be sent to
   */
  private readonly onMissed: (shard: number) => void

  /**
   * @param link link between the shards
   * @param name slot group name
   * @param mover packs and unpacks what lives in a slot
   * @param logger hears about failed moves
   * @param onMissed hears about shards that couldn't be sent to
   */
  public constructor(
    link: ShardLink,
    name: string,
    mover: SlotMover,
    logger: Logger,
    onMissed: (shard: number) => void,
  ) {
    this.link = link
    this.mover = mover
    this.table = new SlotTable()
    this.logger = logger
    this.onMissed = onMissed
    this.prefix = `netify:slots:${name}`
    this.held = new Uint8Array(SlotTable.size)
    this.count = 0
    this.thaws = new Map<number, PromiseWithResolvers<undefined>>()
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
    return this.link.members.ids.filter(
      (shard: number): boolean => shard !== this.link.id,
    )
  }

  /**
   * The shard holding a slot, or null
   * @param slot the slot
   */
  public ownerOfSlot(slot: number): number | null {
    if (this.holds(slot)) return this.link.id

    const owner = this.table.owners[slot] ?? SlotTable.nobody
    if (owner === SlotTable.nobody || owner === this.link.id) return null

    return this.link.members.has(owner) ? owner : null
  }

  /**
   * Whether this shard serves a slot, frozen included
   * @param slot the slot
   */
  public holds(slot: number): boolean {
    return !this.stopped && this.held[slot] !== 0
  }

  /**
   * Whether this shard is serving a slot right now, frozen ones not included
   * @param slot the slot
   */
  public serves(slot: number): boolean {
    return this.held[slot] === 1
  }

  /**
   * Resolves once a slot isn't on the move
   * @param slot the slot
   */
  public whenSettled(slot: number): Promise<undefined> {
    if (this.held[slot] !== 2) return Promise.resolve<undefined>(undefined)

    const known = this.thaws.get(slot)
    if (known !== undefined) return known.promise

    const thaw = Promise.withResolvers<undefined>()
    this.thaws.set(slot, thaw)
    return thaw.promise
  }

  /**
   * Stops serving every slot and leaves what's in them alone
   */
  public close(): void {
    this.stopped = true
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (this.held[slot] !== 1) continue

      this.held[slot] = 0
      this.count -= 1
    }

    for (const slot of [...this.thaws.keys()]) this.thaw(slot)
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
    this.table.retarget(this.link.members.ids, this.overrides, this.draining)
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
    this.held[slot] = this.stopped ? 0 : 1
    if (this.stopped) this.count -= 1
    this.mover.restore(slot)
    this.thaw(slot)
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
    this.thaw(slot)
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
    this.thaw(slot)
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
    this.tell('owner', triples)
  }

  /**
   * Sends every other shard something, noting who couldn't be sent to
   * @param name the short topic name
   * @param data what to say
   */
  public tell(name: string, data: unknown): void {
    for (const shard of this.others()) this.say(shard, name, data)
  }

  /**
   * Says everything again to a shard that can't read a table
   * @param shard the shard
   */
  public repeat(shard: number): void {
    const self = this.link.id
    const triples: number[] = []
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (this.held[slot] === 0) continue
      triples.push(slot, self, this.table.stamps[slot] ?? 0)
    }

    this.say(shard, 'owner', triples)
    if (this.draining.has(self)) this.say(shard, 'drain', self)
    if (this.coordinator() === self) this.say(shard, 'override', this.pairs())
  }

  /**
   * Sends one shard something, noting if it couldn't be sent to
   * @param shard the shard
   * @param name the short topic name
   * @param data what to say
   */
  public say(shard: number, name: string, data: unknown): void {
    if (!this.link.send(shard, this.topic(name), data)) this.onMissed(shard)
  }

  /**
   * Takes news of slot holders, settling a slot two shards think they hold
   * @param data slot, holder and stamp, repeated
   * @param from the shard that sent it
   */
  public hear(data: unknown, from: number): void {
    if (this.stopped || !Array.isArray(data)) return

    const kept: number[] = []
    for (let index = 0; index + 2 < data.length; index += 3) {
      const slot: unknown = data[index]
      const owner: unknown = data[index + 1]
      const stamp: unknown = data[index + 2]
      if (!SlotTable.isSlot(slot) || typeof owner !== 'number') continue
      if (typeof stamp !== 'number' || owner !== from) continue

      this.placed(slot, from, stamp, kept)
    }

    if (kept.length > 0) this.announce(kept)
  }

  /**
   * What this shard knows about where slots live
   * @param ready whether it has read the others yet
   */
  public snapshot(ready: boolean): SlotSnapshot {
    return {
      owners: this.table.owners,
      stamps: this.table.stamps,
      overrides: this.pairs(),
      draining: [...this.draining],
      ready,
    }
  }

  /**
   * Merges what another shard knows
   * @param snapshot its table, overrides and draining shards
   * @param from the shard
   * @param fresh whether this shard has yet to read the others
   */
  public merge(snapshot: SlotSnapshot, from: number, fresh: boolean): void {
    if (this.stopped || !SlotState.isSnapshot(snapshot)) return

    this.mergeOwners(snapshot, from)
    if (!snapshot.draining.includes(from)) this.draining.delete(from)
    else if (this.link.members.has(from)) this.draining.add(from)

    this.mergeOverrides(snapshot, from, fresh)
    this.retarget()
  }

  /**
   * Counts a shard in again after it started over
   * @param shard the shard
   */
  public revive(shard: number): void {
    if (this.draining.delete(shard)) this.retarget()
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
      if (to !== SlotTable.nobody && !this.link.members.has(to)) continue

      if (to === SlotTable.nobody) this.overrides.delete(slot)
      else this.overrides.set(slot, to)
    }

    this.retarget()
  }

  /**
   * The shard that runs the balancer
   */
  public coordinator(): number {
    const members = this.link.members.ids
    return (
      members.find((shard: number): boolean => !this.draining.has(shard)) ??
      this.link.id
    )
  }

  /**
   * Throws everything away after this shard lost its place
   */
  public fence(): void {
    const lost = [...this.held.keys()].filter(
      (slot: number): boolean => this.held[slot] !== 0,
    )
    this.close()
    this.held.fill(0)
    this.count = 0
    this.tally.dropped += lost.length
    for (const slot of lost) this.mover.drop(slot)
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

  /**
   * Tells whoever waited that a slot stopped moving
   * @param slot the slot
   */
  private thaw(slot: number): void {
    this.thaws.get(slot)?.resolve(undefined)
    this.thaws.delete(slot)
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
   * Learns that another shard holds a slot
   * @param slot the slot
   * @param from the shard
   * @param stamp its hand changes
   * @param kept gathers slots this shard keeps
   */
  private placed(
    slot: number,
    from: number,
    stamp: number,
    kept: number[],
  ): void {
    if (this.held[slot] === 2) return
    if (this.held[slot] === 0) {
      this.table.learn(slot, from, stamp)
      return
    }

    if (!this.clash(slot, from, stamp)) return
    kept.push(slot, this.link.id, this.table.stamps[slot] ?? 0)
  }

  /**
   * Learns slot holders from another shard's table
   * @param snapshot the table
   * @param from the shard
   */
  private mergeOwners(snapshot: SlotSnapshot, from: number): void {
    const { owners, stamps, ready } = snapshot
    const kept: number[] = []
    for (let slot = 0; slot < SlotTable.size; slot++) {
      const owner = owners[slot] ?? SlotTable.nobody
      const stamp = stamps[slot] ?? 0
      if (owner === from && ready !== undefined) {
        this.placed(slot, from, stamp, kept)
      } else if (this.held[slot] === 0) {
        const holder = owner === this.link.id ? SlotTable.nobody : owner
        this.table.learn(slot, holder, stamp)
      }
    }

    if (kept.length > 0) this.announce(kept)
  }

  /**
   * Takes the balancer's choices from another shard's snapshot
   * @param snapshot the snapshot
   * @param from the shard
   * @param fresh whether this shard has yet to read the others
   */
  private mergeOverrides(
    snapshot: SlotSnapshot,
    from: number,
    fresh: boolean,
  ): void {
    const coordinator = this.coordinator()
    if (from === coordinator && snapshot.ready !== false) {
      this.overrides.clear()
      this.steer(snapshot.overrides)
      return
    }

    const isEmpty = this.overrides.size === 0
    if (fresh && isEmpty && coordinator === this.link.id) {
      this.steer(snapshot.overrides)
    }
  }

  /**
   * The balancer's choices as slot and shard pairs
   */
  private pairs(): number[] {
    const pairs: number[] = []
    for (const [slot, to] of this.overrides) pairs.push(slot, to)

    return pairs
  }

  /**
   * Whether another shard sent a whole table
   * @param value what it sent
   */
  private static isSnapshot(value: unknown): value is SlotSnapshot {
    if (typeof value !== 'object' || value === null) return false

    const { owners, stamps, overrides, draining } =
      value as Partial<SlotSnapshot>
    return (
      owners instanceof Uint16Array &&
      owners.length === SlotTable.size &&
      stamps instanceof Uint32Array &&
      stamps.length === SlotTable.size &&
      Array.isArray(overrides) &&
      Array.isArray(draining)
    )
  }
}
