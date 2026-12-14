import { ConsoleLogger, type Logger } from '../../../logger/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import { ShardStoppedError } from '../../link/error/index.ts'
import { ShardLink } from '../../link/index.ts'
import { SlotBalancer, type SlotLoad } from '../balancer/index.ts'
import type { SlotMover } from '../mover/index.ts'
import { SlotTable } from '../table/index.ts'

/**
 * Settings for ShardSlots
 */
export type ShardSlotsOptions = {
  /**
   * Link between the shards
   */
  readonly link: ShardLink

  /**
   * Names this set of slots, the same on every shard
   */
  readonly name: string

  /**
   * Packs and unpacks what lives in a slot
   */
  readonly mover: SlotMover

  /**
   * Whether busy slots move to quiet shards, true by default
   */
  readonly balance?: boolean

  /**
   * Share of the mean load a shard may sit above it, 0.2 by default
   */
  readonly tolerance?: number

  /**
   * Milliseconds the cluster must hold still before free slots are taken, 3000 with discovery
   */
  readonly settle?: number

  /**
   * Most moves out at once, 4 by default
   */
  readonly concurrency?: number

  /**
   * Milliseconds between load reports to the balancer, 2000 by default
   */
  readonly interval?: number

  /**
   * Hears about moves that failed, the console by default
   */
  readonly logger?: Logger
}

/**
 * Counts since the slots opened
 */
export type ShardSlotsStats = {
  /**
   * Slots held now
   */
  readonly held: number

  /**
   * Slots on their way out now
   */
  readonly moving: number

  /**
   * Slots that moved out
   */
  readonly sent: number

  /**
   * Slots that moved in
   */
  readonly received: number

  /**
   * Free slots taken
   */
  readonly adopted: number

  /**
   * Moves the other shard turned down
   */
  readonly refused: number

  /**
   * Slots thrown away
   */
  readonly dropped: number
}

/**
 * One slot inside a move
 */
type Parcel = {
  /**
   * The slot
   */
  readonly slot: number

  /**
   * How many times it will have changed hands
   */
  readonly stamp: number

  /**
   * Everything in the slot
   */
  readonly bytes: Uint8Array
}

/**
 * What a move asks the new shard to take
 */
type Offer = {
  /**
   * Names this one move
   */
  readonly key: string

  /**
   * The slots in it
   */
  readonly parcels: readonly Parcel[]
}

/**
 * Which slots of a move a shard took
 */
type Answer = {
  /**
   * One flag per slot, or null if the move never arrived
   */
  readonly taken: readonly boolean[] | null

  /**
   * The process that answered
   */
  readonly process: string
}

/**
 * A move taken here and what came of each slot
 */
type Receipt = {
  /**
   * One flag per slot
   */
  readonly taken: readonly boolean[]

  /**
   * When it arrived
   */
  readonly at: number
}

/**
 * What a shard knows about where slots live
 */
type Snapshot = {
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
}

/**
 * A free slot promised to another shard
 */
type Reservation = {
  /**
   * The shard it's promised to
   */
  readonly shard: number

  /**
   * When the promise runs out
   */
  readonly until: number
}

/**
 * What came of a move, one flag per slot unless the answer was lost
 */
type Verdict = readonly boolean[] | 'lost' | 'abandoned'

/**
 * A move that left and what came of it
 */
type Ending = {
  /**
   * The slots that went
   */
  readonly parcels: readonly Parcel[]

  /**
   * What came of them
   */
  readonly verdict: Verdict
}

/**
 * Splits keys into slots and keeps every slot on exactly one shard as shards come, go and fill up
 * @class
 */
export class ShardSlots {
  /**
   * Milliseconds between upkeep rounds
   */
  private static readonly tickEvery: number = 250

  /**
   * Milliseconds between looks for free slots
   */
  private static readonly surveyEvery: number = 1000

  /**
   * Milliseconds a free slot stays promised
   */
  private static readonly reserveFor: number = 10000

  /**
   * Milliseconds move answers are kept
   */
  private static readonly keepAnswers: number = 600000

  /**
   * Longest wait between checks on an unanswered move
   */
  private static readonly maxPoll: number = 2000

  /**
   * Most moves the balancer plans at once
   */
  private static readonly planLimit: number = 32

  /**
   * Most slots in one move
   */
  private static readonly batchSize: number = 64

  /**
   * Bytes a move is filled to
   */
  private static readonly batchBytes: number = 4 * 1024 * 1024

  /**
   * Link between the shards
   */
  public readonly link: ShardLink

  /**
   * Names this set of slots
   */
  public readonly name: string

  /**
   * Packs and unpacks what lives in a slot
   */
  private readonly mover: SlotMover

  /**
   * Where slots live and ought to live
   */
  private readonly table: SlotTable

  /**
   * Picks moves, or null with balancing off
   */
  private readonly balancer: SlotBalancer | null

  /**
   * Hears about moves that failed
   */
  private readonly logger: Logger

  /**
   * Milliseconds the cluster must hold still before free slots are taken
   */
  private readonly settle: number

  /**
   * Most moves out at once
   */
  private readonly concurrency: number

  /**
   * Milliseconds between load reports
   */
  private readonly interval: number

  /**
   * Topic prefix
   */
  private readonly prefix: string

  /**
   * 0 for elsewhere, 1 for held, 2 for frozen on the way out
   */
  private readonly held: Uint8Array

  /**
   * Slots held or frozen
   */
  private count: number

  /**
   * Slots moving out, by the shard they're going to
   */
  private readonly moving: Map<number, number>

  /**
   * Free slots promised to other shards
   */
  private readonly reserved: Map<number, Reservation>

  /**
   * Moves taken here, by key
   */
  private readonly taken: Map<string, Receipt>

  /**
   * Moves out right now
   */
  private batches: number

  /**
   * Last move number used
   */
  private sequence: number

  /**
   * Moves turned down for good, by key, with when
   */
  private readonly declined: Map<string, number>

  /**
   * Slots the balancer sent away from their usual shard
   */
  private readonly overrides: Map<number, number>

  /**
   * Shards on their way out
   */
  private readonly draining: Set<number>

  /**
   * Latest load from each shard, for the balancer
   */
  private readonly loads: Map<number, SlotLoad>

  /**
   * When each load came in
   */
  private readonly reportedAt: Map<number, number>

  /**
   * Running totals
   */
  private readonly tally: {
    sent: number
    received: number
    adopted: number
    refused: number
    dropped: number
  }

  /**
   * Called for each shard that joins
   */
  private readonly joined: (shard: number) => void

  /**
   * Called for each shard that leaves
   */
  private readonly left: (shard: number) => void

  /**
   * Called if this shard loses its place
   */
  private readonly fenced: () => void

  /**
   * Runs upkeep
   */
  private timer: RuntimeTimeout | null

  /**
   * When the members last changed
   */
  private stableSince: number

  /**
   * Clock time free slots wait for after a shard leaves
   */
  private quietUntil: number

  /**
   * When free slots were last looked for
   */
  private lastSurvey: number

  /**
   * When load was last reported
   */
  private lastReport: number

  /**
   * Whether a look for free slots is running
   */
  private surveying: boolean

  /**
   * Whether some held slot may need to move
   */
  private unsettled: boolean

  /**
   * Settles drain, or null
   */
  private emptied: PromiseWithResolvers<undefined> | null

  /**
   * Slots whose mover refused to pack them, already logged
   */
  private readonly stuck: Set<number>

  /**
   * Slots that were busy or refused, tried after the rest
   */
  private readonly deferred: Set<number>

  /**
   * Set by close or a fence
   */
  private stopped: boolean

  /**
   * Sets up slots, use open to start
   * @param options link, name and mover
   */
  private constructor(options: ShardSlotsOptions) {
    this.link = options.link
    this.name = options.name
    this.mover = options.mover
    this.table = new SlotTable()
    this.balancer =
      options.balance === false
        ? null
        : new SlotBalancer(
            options.tolerance === undefined
              ? {}
              : {
                  /**
                   * Share of the mean a shard may sit above it
                   */
                  tolerance: options.tolerance,
                },
          )
    this.logger = options.logger ?? new ConsoleLogger()
    this.settle = options.settle ?? (options.link.isDynamic ? 3000 : 0)
    this.concurrency = options.concurrency ?? 4
    this.interval = options.interval ?? 2000
    this.prefix = `netify:slots:${options.name}`
    this.held = new Uint8Array(SlotTable.size)
    this.count = 0
    this.moving = new Map<number, number>()
    this.reserved = new Map<number, Reservation>()
    this.taken = new Map<string, Receipt>()
    this.batches = 0
    this.sequence = 0
    this.declined = new Map<string, number>()
    this.overrides = new Map<number, number>()
    this.draining = new Set<number>()
    this.loads = new Map<number, SlotLoad>()
    this.reportedAt = new Map<number, number>()
    this.tally = { sent: 0, received: 0, adopted: 0, refused: 0, dropped: 0 }
    this.timer = null
    this.stableSince = performance.now()
    this.quietUntil = 0
    this.lastSurvey = -Infinity
    this.lastReport = performance.now()
    this.surveying = false
    this.unsettled = false
    this.emptied = null
    this.stuck = new Set<number>()
    this.deferred = new Set<number>()
    this.stopped = false
    this.joined = (): void => {
      this.changed()
    }
    this.left = (shard: number): void => {
      this.draining.delete(shard)
      this.loads.delete(shard)
      this.reportedAt.delete(shard)
      for (const [slot, to] of [...this.overrides]) {
        if (to === shard) this.overrides.delete(slot)
      }

      this.quietUntil = Math.max(
        this.quietUntil,
        performance.now() + this.link.grace,
      )
      this.changed()
    }
    this.fenced = (): void => {
      this.fence()
    }
  }

  /**
   * Starts keeping slots on a link
   * @param options link, name and mover
   */
  public static of(options: ShardSlotsOptions): ShardSlots {
    const reason = ShardSlots.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const slots = new ShardSlots(options)
    slots.listen()
    slots.retarget()
    void slots.catchUp().then((): void => {
      slots.tick()
    })
    slots.timer = setInterval((): void => {
      slots.tick()
    }, ShardSlots.tickEvery)
    slots.timer.unref()
    return slots
  }

  /**
   * Checks the options
   * @param options what the caller passed in
   */
  private static refusal(options: ShardSlotsOptions): string | null {
    if (!options.link.isOpen) return 'Link is closed'
    if (options.name === '') return 'Name is empty'

    const concurrency = options.concurrency ?? 4
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      return 'Concurrency is invalid'
    }

    const settle = options.settle ?? 0
    if (!Number.isFinite(settle) || settle < 0) return 'Settle is invalid'

    const interval = options.interval ?? 2000
    if (!Number.isInteger(interval) || interval < 10) {
      return 'Interval is invalid'
    }

    return null
  }

  /**
   * The slot a key falls in
   * @param key a zone, room or player
   */
  public static slotOf(key: string | number): number {
    return SlotTable.slotOf(key)
  }

  /**
   * The shard serving a key, or null while nobody is
   * @param key a zone, room or player
   */
  public ownerOf(key: string | number): number | null {
    return this.ownerOfSlot(SlotTable.slotOf(key))
  }

  /**
   * The shard serving a slot, or null while nobody is
   * @param slot the slot
   */
  public ownerOfSlot(slot: number): number | null {
    if (this.held[slot] !== 0) return this.link.id

    const owner = this.table.owners[slot] ?? SlotTable.nobody
    if (owner === SlotTable.nobody || owner === this.link.id) return null

    return this.link.has(owner) ? owner : null
  }

  /**
   * Whether this shard serves a key, frozen slots included
   * @param key a zone, room or player
   */
  public owns(key: string | number): boolean {
    return this.held[SlotTable.slotOf(key)] !== 0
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
  public get stats(): ShardSlotsStats {
    return { ...this.tally, held: this.count, moving: this.moving.size }
  }

  /**
   * Moves every slot to other shards and waits for the last one or the timeout
   * @param timeout most milliseconds to wait, 30000 by default
   */
  public async drain(timeout = 30000): Promise<void> {
    if (!(timeout >= 0)) throw new RangeError('Timeout is invalid')

    const self = this.link.id
    if (!this.draining.has(self)) {
      this.draining.add(self)
      this.link.broadcast(this.topic('drain'), self)
      this.retarget()
    }

    this.checkEmpty()
    if (this.count === 0) return

    this.emptied ??= Promise.withResolvers<undefined>()
    const late = Promise.withResolvers<boolean>()
    const timer = setTimeout((): void => {
      late.resolve(true)
    }, timeout)

    const timedOut = await Promise.race<boolean>([
      this.emptied.promise.then((): boolean => false),
      late.promise,
    ])
    clearTimeout(timer)
    if (timedOut && this.count > 0) {
      this.logger.warn({ slots: this.count }, 'Slots were left behind')
    }
  }

  /**
   * Stops upkeep and stops answering other shards
   */
  public close(): void {
    if (this.timer !== null) clearInterval(this.timer)
    this.timer = null
    this.stopped = true
    this.link
      .unhandle(this.topic('claims'))
      .unhandle(this.topic('adopt'))
      .unhandle(this.topic('holds'))
      .unhandle(this.topic('table'))
      .off(this.topic('owner'))
      .off(this.topic('load'))
      .off(this.topic('override'))
      .off(this.topic('drain'))
      .offJoin(this.joined)
      .offLeave(this.left)
      .offFence(this.fenced)
    this.emptied?.resolve(undefined)
    this.emptied = null
  }

  /**
   * Full topic name
   * @param name the short name
   */
  private topic(name: string): string {
    return `${this.prefix}:${name}`
  }

  /**
   * Answers the other shards
   */
  private listen(): void {
    this.link
      .handle(this.topic('claims'), (data: unknown, from: number): number[] =>
        this.claims(data, from),
      )
      .handle(this.topic('adopt'), (data: unknown, from: number): boolean[] =>
        this.adopt(data as Offer, from),
      )
      .handle(this.topic('holds'), (data: unknown): Answer =>
        this.answer(String(data)),
      )
      .handle(this.topic('table'), (): Snapshot => this.snapshot())
      .on(this.topic('owner'), (data: unknown, from: number): void => {
        this.hear(data, from)
      })
      .on(this.topic('load'), (data: unknown, from: number): void => {
        this.record(from, data)
      })
      .on(this.topic('override'), (data: unknown): void => {
        this.steer(data)
      })
      .on(this.topic('drain'), (data: unknown): void => {
        if (typeof data !== 'number' || !this.link.has(data)) return

        this.draining.add(data)
        this.retarget()
      })
      .onJoin(this.joined)
      .onLeave(this.left)
      .onFence(this.fenced)
  }

  /**
   * Learns where slots live from the first shard that answers
   */
  private async catchUp(): Promise<void> {
    const others = this.others()
    if (others.length === 0) return

    const snapshot = await Promise.any(
      others.map((shard: number): Promise<Snapshot> =>
        this.link.request<Snapshot>(shard, this.topic('table'), null),
      ),
    ).catch((): null => null)
    if (snapshot === null || this.stopped) return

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
   * Members other than this shard
   */
  private others(): number[] {
    return this.link.members.filter(
      (shard: number): boolean => shard !== this.link.id,
    )
  }

  /**
   * Recomputes where slots ought to live
   */
  private retarget(): void {
    this.table.retarget(this.link.members, this.overrides, this.draining)
    this.unsettled = true
  }

  /**
   * Notes a change of members
   */
  private changed(): void {
    this.stableSince = performance.now()
    this.retarget()
  }

  /**
   * One round of upkeep
   */
  private tick(): void {
    if (this.stopped) return

    const now = performance.now()
    this.shed()
    this.checkEmpty()
    if (!this.surveying && this.ready(now)) void this.survey(now)

    if (now - this.lastReport < this.interval) return

    this.lastReport = now
    this.report(now)
    this.balance(now)
    this.prune(now)
  }

  /**
   * Whether it's time to look for free slots
   * @param now the clock
   */
  private ready(now: number): boolean {
    if (this.draining.has(this.link.id)) return false
    if (now - this.stableSince < this.settle) return false
    if (now < this.quietUntil) return false

    return now - this.lastSurvey >= ShardSlots.surveyEvery
  }

  /**
   * Starts moving held slots that ought to live elsewhere, a batch per shard
   */
  private shed(): void {
    if (!this.unsettled || this.stopped) return

    const self = this.link.id
    const targets = this.table.targets
    const groups = new Map<number, number[]>()
    const later: number[] = []
    let waiting = false
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (this.held[slot] !== 1 || this.moving.has(slot)) continue

      const target = targets[slot] ?? SlotTable.nobody
      if (target === self || target === SlotTable.nobody) continue
      if (!this.link.has(target)) continue

      if (this.deferred.has(slot)) {
        later.push(slot)
        continue
      }

      if (!this.batch(groups, target, slot)) waiting = true
    }

    for (const slot of later) {
      this.batch(groups, targets[slot] ?? SlotTable.nobody, slot)
    }

    this.unsettled = waiting || later.length > 0
    for (const [to, slots] of groups) void this.move(slots, to)
  }

  /**
   * Adds a slot to the batch for its shard, false if there's no room
   * @param groups batches so far
   * @param target the shard
   * @param slot the slot
   */
  private batch(
    groups: Map<number, number[]>,
    target: number,
    slot: number,
  ): boolean {
    const group = groups.get(target) ?? this.group(groups, target)
    if (group === null || group.length >= ShardSlots.batchSize) return false

    group.push(slot)
    return true
  }

  /**
   * A new batch for a shard, or null with too many moves out
   * @param groups batches so far
   * @param target the shard
   */
  private group(
    groups: Map<number, number[]>,
    target: number,
  ): number[] | null {
    if (this.batches + groups.size >= this.concurrency) return null

    const group: number[] = []
    groups.set(target, group)
    return group
  }

  /**
   * Moves some slots to another shard, never leaving one on both
   * @param slots the slots
   * @param to where they go
   */
  private async move(slots: readonly number[], to: number): Promise<void> {
    this.batches += 1
    for (const slot of slots) this.moving.set(slot, to)

    const deferred = this.deferred.size
    let moved = false
    try {
      const ending = await this.hand(slots, to)
      if (ending !== null) this.finish(to, ending)
      moved = ending !== null
    } finally {
      for (const slot of slots) this.moving.delete(slot)
      this.batches -= 1
      this.unsettled = true
      this.checkEmpty()
      if (moved || this.deferred.size > deferred) this.shed()
    }
  }

  /**
   * Packs slots and offers them, giving what came of it or null if none left
   * @param slots the slots
   * @param to where they go
   */
  private async hand(
    slots: readonly number[],
    to: number,
  ): Promise<Ending | null> {
    let process: string
    try {
      process = await this.link.request<string>(
        to,
        ShardLink.instanceTopic,
        null,
      )
    } catch (err) {
      this.logger.debug({ err, to }, 'Slot move is waiting')
      return null
    }

    const parcels = this.wrap(slots, to)
    if (parcels.length === 0) return null

    const key = `${this.link.process}:${String(++this.sequence)}`
    const offer: Offer = { key, parcels }
    try {
      const taken = await this.link.request<unknown>(
        to,
        this.topic('adopt'),
        offer,
      )
      if (ShardSlots.isVerdict(taken, parcels.length)) {
        return { parcels, verdict: taken }
      }
    } catch (err) {
      this.logger.debug({ err, to }, 'Slot move went unanswered')
    }

    return { parcels, verdict: await this.chase(key, to, process, parcels) }
  }

  /**
   * Freezes and packs the slots still bound for a shard
   * @param slots the slots
   * @param to where they go
   */
  private wrap(slots: readonly number[], to: number): Parcel[] {
    const parcels: Parcel[] = []
    let size = 0
    for (const slot of slots) {
      if (this.stopped || size >= ShardSlots.batchBytes) break
      if (this.held[slot] !== 1 || this.table.targets[slot] !== to) continue

      let bytes: Uint8Array | null
      try {
        bytes = this.mover.pack(slot)
      } catch (err) {
        if (!this.stuck.has(slot)) {
          this.logger.warn({ err, slot }, 'Slot could not be packed')
        }

        this.stuck.add(slot)
        this.deferred.add(slot)
        continue
      }

      this.stuck.delete(slot)
      if (bytes === null) {
        this.deferred.add(slot)
        continue
      }

      this.deferred.delete(slot)

      this.held[slot] = 2
      size += bytes.length
      parcels.push({ slot, stamp: (this.table.stamps[slot] ?? 0) + 1, bytes })
    }

    return parcels
  }

  /**
   * Whether a reply is one flag per slot
   * @param value the reply
   * @param size slots in the move
   */
  private static isVerdict(value: unknown, size: number): value is boolean[] {
    return (
      Array.isArray(value) &&
      value.length === size &&
      value.every((flag: unknown): boolean => typeof flag === 'boolean')
    )
  }

  /**
   * Keeps asking the other shard about a move for a sure answer
   * @param key names the move
   * @param to where it went
   * @param process the process that was there
   * @param parcels the slots in it
   */
  private async chase(
    key: string,
    to: number,
    process: string,
    parcels: readonly Parcel[],
  ): Promise<Verdict> {
    for (let delay = 100; ; delay = Math.min(delay * 2, ShardSlots.maxPoll)) {
      if (this.stopped) return 'abandoned'
      if (!this.link.has(to)) return 'lost'

      try {
        const answer = await this.link.request<Answer>(
          to,
          this.topic('holds'),
          key,
        )
        if (answer.process !== process) return 'lost'
        if (answer.taken === null) return parcels.map((): boolean => false)
        if (ShardSlots.isVerdict(answer.taken, parcels.length)) {
          return answer.taken
        }
      } catch (error) {
        if (error instanceof ShardStoppedError) return 'lost'
      }

      await Runtime.current.sleep(delay)
    }
  }

  /**
   * Settles each slot of a move once it ended
   * @param to where they went
   * @param ending the slots and what came of them
   */
  private finish(to: number, ending: Ending): void {
    const { parcels, verdict } = ending
    if (verdict === 'abandoned') return

    for (let index = 0; index < parcels.length; index++) {
      const parcel = parcels[index]
      if (parcel === undefined || this.held[parcel.slot] !== 2) continue

      const slot = parcel.slot
      if (verdict !== 'lost' && verdict[index] !== true) {
        this.tally.refused += 1
        this.held[slot] = 1
        this.mover.restore(slot)
        continue
      }

      this.held[slot] = 0
      this.count -= 1
      this.table.stamps[slot] = parcel.stamp
      if (verdict === 'lost') {
        this.tally.dropped += 1
        this.table.owners[slot] = SlotTable.nobody
        this.mover.drop(slot)
        continue
      }

      this.tally.sent += 1
      this.table.owners[slot] = to
      this.mover.release(slot, to)
    }

    if (verdict === 'lost') {
      this.logger.warn(
        { to, slots: parcels.length },
        'Slots were lost in a move',
      )
    }
  }

  /**
   * Takes the slots another shard is handing over
   * @param offer what it sent
   * @param from the shard handing them over
   */
  private adopt(offer: Offer, from: number): boolean[] {
    const { key, parcels } = offer
    if (typeof key !== 'string' || !Array.isArray(parcels)) return []

    const known = this.taken.get(key)
    if (known !== undefined) return [...known.taken]
    if (this.stopped || this.declined.has(key)) {
      return parcels.map((): boolean => false)
    }

    const taken = parcels.map((parcel: Parcel): boolean =>
      this.take(parcel, from),
    )
    this.taken.set(key, { taken, at: performance.now() })

    const announced: number[] = []
    parcels.forEach((parcel: Parcel, index: number): void => {
      const slot = parcel.slot
      if (taken[index] !== true) return

      announced.push(slot, this.link.id, this.table.stamps[slot] ?? 0)
    })

    if (announced.length > 0) this.announce(announced)
    return taken
  }

  /**
   * Takes one slot of a move, false to turn it down
   * @param parcel the slot and its contents
   * @param from the shard handing it over
   */
  private take(parcel: Parcel, from: number): boolean {
    const { slot, stamp, bytes } = parcel
    if (!SlotTable.isSlot(slot) || !(bytes instanceof Uint8Array)) return false
    if (!Number.isInteger(stamp) || this.held[slot] !== 0) return false

    try {
      this.mover.unpack(slot, bytes, from)
    } catch (err) {
      this.logger.warn({ err, slot, from }, 'Slot was turned down')
      return false
    }

    this.keep(slot)
    this.table.owners[slot] = this.link.id
    this.table.stamps[slot] = Math.max(stamp, this.table.stamps[slot] ?? 0)
    this.tally.received += 1
    return true
  }

  /**
   * Says what came of a move, turning it down for good if it never arrived
   * @param key names the move
   */
  private answer(key: string): Answer {
    const receipt = this.taken.get(key)
    if (receipt === undefined) this.declined.set(key, performance.now())

    return { taken: receipt?.taken ?? null, process: this.link.process }
  }

  /**
   * Which of the asked slots this shard holds or has a better claim to
   * @param data the slots another shard wants
   * @param from the shard asking
   */
  private claims(data: unknown, from: number): number[] {
    if (!Array.isArray(data)) return []

    const self = this.link.id
    const now = performance.now()
    const keen = !this.stopped && !this.draining.has(self)
    const held: number[] = []
    for (const slot of data) {
      if (!SlotTable.isSlot(slot)) continue

      const mine = this.held[slot] !== 0 || this.moving.has(slot)
      const first = keen && this.table.targets[slot] === self && self < from
      if (mine || first) {
        held.push(slot)
        continue
      }

      this.reserved.set(slot, {
        shard: from,
        until: now + ShardSlots.reserveFor,
      })
    }

    return held
  }

  /**
   * Takes free slots meant for this shard once no other shard claims them
   * @param now the clock
   */
  private async survey(now: number): Promise<void> {
    const wanted = this.wanted(now)
    if (wanted.length === 0) return

    this.surveying = true
    this.lastSurvey = now
    const since = this.stableSince
    try {
      const free = await this.ask(wanted)
      if (free === null || this.stopped || this.stableSince !== since) return

      const adopted: number[] = []
      for (const slot of free) {
        if (this.held[slot] !== 0 || this.isPromised(slot, performance.now())) {
          continue
        }

        if (this.table.targets[slot] !== this.link.id) continue

        const stamp = (this.table.stamps[slot] ?? 0) + 1
        this.keep(slot)
        this.table.owners[slot] = this.link.id
        this.table.stamps[slot] = stamp
        this.tally.adopted += 1
        adopted.push(slot, this.link.id, stamp)
      }

      if (adopted.length > 0) this.announce(adopted)
    } finally {
      this.surveying = false
    }
  }

  /**
   * Free slots that ought to live here
   * @param now the clock
   */
  private wanted(now: number): number[] {
    const self = this.link.id
    const wanted: number[] = []
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (this.held[slot] !== 0 || this.table.targets[slot] !== self) continue
      if (!this.isPromised(slot, now)) wanted.push(slot)
    }

    return wanted
  }

  /**
   * Whether a free slot is promised to another shard
   * @param slot the slot
   * @param now the clock
   */
  private isPromised(slot: number, now: number): boolean {
    const reservation = this.reserved.get(slot)
    if (reservation === undefined) return false
    if (reservation.until > now && this.link.has(reservation.shard)) return true

    this.reserved.delete(slot)
    return false
  }

  /**
   * Asks every other shard which slots it holds, giving the free ones or null if any can't answer
   * @param wanted the slots
   */
  private async ask(wanted: readonly number[]): Promise<number[] | null> {
    const answers = await Promise.allSettled(
      this.others().map((shard: number): Promise<number[]> =>
        this.link.request<number[]>(shard, this.topic('claims'), wanted),
      ),
    )

    const claimed = new Set<number>()
    for (const answer of answers) {
      if (answer.status === 'fulfilled') {
        for (const slot of answer.value) claimed.add(slot)
        continue
      }

      const reason: unknown = answer.reason
      if (!(reason instanceof ShardStoppedError)) {
        this.logger.debug({ err: reason }, 'Slot survey is waiting')
        return null
      }
    }

    return wanted.filter((slot: number): boolean => !claimed.has(slot))
  }

  /**
   * Marks a slot as held here
   * @param slot the slot
   */
  private keep(slot: number): void {
    this.held[slot] = 1
    this.count += 1
    this.reserved.delete(slot)
    this.unsettled = true
  }

  /**
   * Tells every shard who holds some slots now
   * @param triples slot, holder and stamp, repeated
   */
  private announce(triples: readonly number[]): void {
    if (this.link.members.length > 1) {
      this.link.broadcast(this.topic('owner'), triples)
    }
  }

  /**
   * Takes news of slot holders, settling a slot two shards think they hold
   * @param data slot, holder and stamp, repeated
   * @param from the shard that sent it
   */
  private hear(data: unknown, from: number): void {
    if (!Array.isArray(data)) return

    for (let index = 0; index + 2 < data.length; index += 3) {
      const slot: unknown = data[index]
      const owner: unknown = data[index + 1]
      const stamp: unknown = data[index + 2]
      if (!SlotTable.isSlot(slot) || typeof owner !== 'number') continue
      if (typeof stamp !== 'number' || owner !== from) continue

      if (this.held[slot] === 2) continue
      if (this.held[slot] === 1 && owner !== this.link.id) {
        this.clash(slot, owner, stamp)
        continue
      }

      this.table.learn(slot, owner, stamp)
    }
  }

  /**
   * Settles a slot another shard says it holds too, newer or lower id winning
   * @param slot the slot
   * @param owner the other shard
   * @param stamp its hand changes
   */
  private clash(slot: number, owner: number, stamp: number): void {
    const mine = this.table.stamps[slot] ?? 0
    const keeps = mine > stamp || (mine === stamp && this.link.id < owner)
    this.logger.warn({ slot, owner, keeps }, 'Slot was held twice')
    if (keeps) {
      this.announce([slot, this.link.id, mine])
      return
    }

    this.held[slot] = 0
    this.count -= 1
    this.tally.dropped += 1
    this.table.owners[slot] = owner
    this.table.stamps[slot] = stamp
    this.mover.drop(slot)
  }

  /**
   * What this shard knows about where slots live
   */
  private snapshot(): Snapshot {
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
   * Applies the balancer's choices
   * @param data slot and shard pairs, nobody to clear
   */
  private steer(data: unknown): void {
    if (!Array.isArray(data)) return

    for (let index = 0; index + 1 < data.length; index += 2) {
      const slot: unknown = data[index]
      const to: unknown = data[index + 1]
      if (!SlotTable.isSlot(slot) || typeof to !== 'number') continue

      if (to === SlotTable.nobody) this.overrides.delete(slot)
      else this.overrides.set(slot, to)
    }

    this.retarget()
  }

  /**
   * The shard that runs the balancer
   */
  private coordinator(): number {
    const members = this.link.members
    return (
      members.find((shard: number): boolean => !this.draining.has(shard)) ??
      this.link.id
    )
  }

  /**
   * Sends the weight of each busy slot to the balancer
   * @param now the clock
   */
  private report(now: number): void {
    if (this.balancer === null) return

    const weights: number[] = []
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (this.held[slot] !== 1) continue

      const weight = this.mover.weight(slot)
      if (weight > 0) weights.push(slot, weight)
    }

    const coordinator = this.coordinator()
    if (coordinator === this.link.id) this.record(coordinator, weights, now)
    else this.link.send(coordinator, this.topic('load'), weights)
  }

  /**
   * Keeps a shard's load for the balancer
   * @param shard who sent it
   * @param data slot and weight pairs
   * @param now the clock
   */
  private record(shard: number, data: unknown, now = performance.now()): void {
    if (!Array.isArray(data)) return

    const load = new Map<number, number>()
    for (let index = 0; index + 1 < data.length; index += 2) {
      const slot: unknown = data[index]
      const weight: unknown = data[index + 1]
      if (!SlotTable.isSlot(slot) || typeof weight !== 'number') continue
      if (Number.isFinite(weight) && weight > 0) load.set(slot, weight)
    }

    this.loads.set(shard, load)
    this.reportedAt.set(shard, now)
  }

  /**
   * Moves one busy slot if the shards are uneven, from the coordinator only
   * @param now the clock
   */
  private balance(now: number): void {
    const balancer = this.balancer
    if (balancer === null || this.coordinator() !== this.link.id) return

    const loads = new Map<number, SlotLoad>()
    for (const shard of this.link.members) {
      if (this.draining.has(shard)) continue

      const at = this.reportedAt.get(shard)
      const load = this.loads.get(shard)
      if (at === undefined || load === undefined) return
      if (now - at > this.interval * 3) return

      loads.set(shard, load)
    }

    const shifts = balancer.plan(loads, ShardSlots.planLimit)
    if (shifts.length === 0) return

    const staying = this.link.members.filter(
      (shard: number): boolean => !this.draining.has(shard),
    )
    const pairs: number[] = []
    for (const shift of shifts) {
      const usual = SlotTable.highest(shift.slot, staying)
      pairs.push(shift.slot, shift.to === usual ? SlotTable.nobody : shift.to)
    }

    this.steer(pairs)
    this.link.broadcast(this.topic('override'), pairs)
    this.loads.clear()
    this.reportedAt.clear()
  }

  /**
   * Forgets old move answers and promises
   * @param now the clock
   */
  private prune(now: number): void {
    for (const [key, receipt] of this.taken) {
      if (now - receipt.at > ShardSlots.keepAnswers) this.taken.delete(key)
    }

    for (const [key, at] of this.declined) {
      if (now - at > ShardSlots.keepAnswers) this.declined.delete(key)
    }

    for (const slot of [...this.reserved.keys()]) this.isPromised(slot, now)
  }

  /**
   * Settles drain once nothing is held, or once there's nowhere left to go
   */
  private checkEmpty(): void {
    const emptied = this.emptied
    if (emptied === null) return

    const nowhere = this.link.members.every((shard: number): boolean =>
      this.draining.has(shard),
    )
    if (this.count > 0 && !nowhere) return

    this.emptied = null
    emptied.resolve(undefined)
  }

  /**
   * Throws everything away after this shard lost its place
   */
  private fence(): void {
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (this.held[slot] === 0) continue

      this.held[slot] = 0
      this.tally.dropped += 1
      this.mover.drop(slot)
    }

    this.count = 0
    this.close()
  }
}
