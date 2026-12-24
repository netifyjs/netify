import { Runtime } from '../../../runtime/index.ts'
import { NoHandlerError } from '../../link/error/absent/index.ts'
import { ShardStoppedError } from '../../link/error/stopped/index.ts'
import { SlotTable } from '../table/index.ts'
import type { SlotAnswer } from '../answer/index.ts'
import { SlotBackoff } from '../backoff/index.ts'
import type { SlotParcel } from '../parcel/index.ts'
import type { SlotState } from '../state/index.ts'
import type { SlotSurvey } from '../survey/index.ts'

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

/**
 * A move taken here and what came of each slot
 */
type Receipt = {
  /**
   * One flag per slot
   */
  readonly taken: readonly boolean[]

  /**
   * Arrival clock time in milliseconds
   */
  readonly at: number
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
  readonly parcels: readonly SlotParcel[]

  /**
   * What came of them
   */
  readonly verdict: Verdict
}

/**
 * Runs outbound and inbound slot handoffs with at-most-once ownership
 * @class
 */
export class SlotTransfer {
  /**
   * Milliseconds move answers are kept
   */
  private static readonly keepAnswers: number = 600000

  /**
   * Longest wait between checks on an unanswered move
   */
  private static readonly maxPoll: number = 2000

  /**
   * Most slots in one move
   */
  private static readonly batchSize: number = 64

  /**
   * Bytes a move is filled to
   */
  private static readonly batchBytes: number = 4 * 1024 * 1024

  /**
   * Most tracked move receipts or declined keys
   */
  private static readonly maxTracked: number = 16_384

  /**
   * Move key that only asks who's there
   */
  private static readonly greeting: string = ''

  /**
   * Shared slot ownership ledger
   */
  private readonly state: SlotState

  /**
   * Most moves out at once
   */
  private readonly concurrency: number

  /**
   * Knows which free slots are promised
   */
  private readonly survey: SlotSurvey

  /**
   * Checks whether drain can settle after a move finishes
   */
  private readonly onEmptiedCheck: () => void

  /**
   * Moves taken here, by key
   */
  private readonly taken: Map<string, Receipt>

  /**
   * Moves turned down for good, by key, with clock time
   */
  private readonly declined: Map<string, number>

  /**
   * Slots whose mover refused to pack them, already logged
   */
  private readonly stuck: Set<number>

  /**
   * Slots that were busy, tried after the rest
   */
  private readonly deferred: Set<number>

  /**
   * Slots other shards turned down
   */
  private readonly backoff: SlotBackoff

  /**
   * Slots turned down here, already logged
   */
  private readonly unwanted: Set<number>

  /**
   * Moves out right now
   */
  private batches: number

  /**
   * Newest move forgotten from each sender's process
   */
  private readonly forgotten: Map<string, number>

  /**
   * Last move number used
   */
  private sequence: number

  /**
   * @param state shared slot ownership ledger
   * @param concurrency most concurrent outbound batches
   * @param survey knows which free slots are promised
   * @param onEmptiedCheck settles drain once no slots remain
   */
  public constructor(
    state: SlotState,
    concurrency: number,
    survey: SlotSurvey,
    onEmptiedCheck: () => void,
  ) {
    this.state = state
    this.concurrency = concurrency
    this.survey = survey
    this.onEmptiedCheck = onEmptiedCheck
    this.taken = new Map<string, Receipt>()
    this.declined = new Map<string, number>()
    this.stuck = new Set<number>()
    this.deferred = new Set<number>()
    this.backoff = new SlotBackoff()
    this.unwanted = new Set<number>()
    this.forgotten = new Map<string, number>()
    this.batches = 0
    this.sequence = 0
  }

  /**
   * Starts moving held slots that ought to live elsewhere, a batch per shard
   */
  public shed(): void {
    if (!this.state.unsettled || this.state.stopped) return

    const self = this.state.link.id
    const targets = this.state.table.targets
    const groups = new Map<number, number[]>()
    const later: number[] = []
    const now = performance.now()
    let waiting = false
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (this.state.held[slot] !== 1 || this.state.moving.has(slot)) continue

      const target = targets[slot] ?? SlotTable.nobody
      if (target === self || target === SlotTable.nobody) continue
      if (!this.state.link.members.has(target)) continue

      if (this.backoff.blocks(slot, target, now)) {
        waiting = true
        continue
      }

      if (this.deferred.has(slot)) {
        later.push(slot)
        continue
      }

      if (!this.batch(groups, target, slot)) waiting = true
    }

    for (const slot of later) {
      this.batch(groups, targets[slot] ?? SlotTable.nobody, slot)
    }

    this.state.unsettled = waiting || later.length > 0
    for (const [to, slots] of groups) void this.move(slots, to)
  }

  /**
   * Takes the slots another shard is handing over
   * @param offer what it sent
   * @param from the shard handing them over
   */
  public adopt(offer: unknown, from: number): boolean[] {
    if (typeof offer !== 'object' || offer === null) return []

    const { key, parcels } = offer as Partial<SlotOffer>
    if (typeof key !== 'string' || !Array.isArray(parcels)) return []

    const known = this.taken.get(key)
    if (known !== undefined) return [...known.taken]
    if (this.state.stopped || this.declined.has(key)) {
      return parcels.map((): boolean => false)
    }

    const taken = parcels.map((parcel: unknown): boolean =>
      this.take(parcel, from),
    )
    this.remember<Receipt>(this.taken, key, { taken, at: performance.now() })

    const announced: number[] = []
    parcels.forEach((parcel: unknown, index: number): void => {
      if (taken[index] !== true) return

      const slot = (parcel as SlotParcel).slot
      announced.push(
        slot,
        this.state.link.id,
        this.state.table.stamps[slot] ?? 0,
      )
    })

    if (announced.length > 0) this.state.announce(announced)
    return taken
  }

  /**
   * Says what came of a move, turning it down for good if it never arrived
   * @param key names the move
   */
  public answer(key: string): SlotAnswer {
    const process = this.state.link.process
    if (key === SlotTransfer.greeting) return { taken: null, process }

    const receipt = this.taken.get(key)
    if (receipt !== undefined) return { taken: receipt.taken, process }
    if (this.isForgotten(key)) return { taken: null, process: '' }

    this.remember<number>(this.declined, key, performance.now())
    return { taken: null, process, sure: true }
  }

  /**
   * Forgets old move answers and declined keys
   * @param now the clock
   */
  public prune(now: number): void {
    for (const [key, receipt] of this.taken) {
      if (now - receipt.at > SlotTransfer.keepAnswers) this.forget(key)
    }

    for (const [key, at] of this.declined) {
      if (now - at > SlotTransfer.keepAnswers) this.declined.delete(key)
    }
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
    if (group === null || group.length >= SlotTransfer.batchSize) return false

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
    for (const slot of slots) this.state.moving.set(slot, to)

    const deferred = this.deferred.size
    let moved = false
    try {
      const ending = await this.hand(slots, to)
      if (ending !== null) this.finish(to, ending)
      moved = ending !== null
    } finally {
      for (const slot of slots) this.state.moving.delete(slot)
      this.batches -= 1
      this.state.unsettled = true
      this.onEmptiedCheck()
      if (moved || this.deferred.size > deferred) this.shed()
    }
  }

  /**
   * Packs slots and offers them, giving what came of it or null
   * @param slots the slots
   * @param to where they go
   */
  private async hand(
    slots: readonly number[],
    to: number,
  ): Promise<Ending | null> {
    const process = await this.greet(to)
    if (process === null) return null

    const parcels = this.wrap(slots, to)
    if (parcels.length === 0) return null

    const key = `${this.state.link.process}:${String(++this.sequence)}`
    const offer: SlotOffer = { key, parcels }
    try {
      const taken = await this.state.link.request<unknown>(
        to,
        this.state.topic('adopt'),
        offer,
      )
      if (SlotTransfer.isVerdict(taken, parcels.length)) {
        return { parcels, verdict: taken }
      }
    } catch (err) {
      this.state.logger.debug({ err, to }, 'Slot move went unanswered')
      if (err instanceof NoHandlerError) {
        return { parcels, verdict: parcels.map((): boolean => false) }
      }
    }

    return { parcels, verdict: await this.chase(key, to, process, parcels) }
  }

  /**
   * Which process has slots open on a shard, or null
   * @param to the shard
   */
  private async greet(to: number): Promise<string | null> {
    try {
      const answer = await this.state.link.request<SlotAnswer>(
        to,
        this.state.topic('holds'),
        SlotTransfer.greeting,
      )
      return answer.process
    } catch (err) {
      this.state.logger.debug({ err, to }, 'Slot move is waiting')
      return null
    }
  }

  /**
   * Freezes and packs the slots still bound for a shard
   * @param slots the slots
   * @param to where they go
   */
  private wrap(slots: readonly number[], to: number): SlotParcel[] {
    const parcels: SlotParcel[] = []
    let size = 0
    for (const slot of slots) {
      if (this.state.stopped || size >= SlotTransfer.batchBytes) break
      if (
        this.state.held[slot] !== 1 ||
        this.state.table.targets[slot] !== to
      ) {
        continue
      }

      let bytes: Uint8Array | null
      try {
        bytes = this.state.mover.pack(slot)
      } catch (err) {
        if (!this.stuck.has(slot)) {
          this.state.logger.warn({ err, slot }, 'Slot could not be packed')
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

      const stamp = this.state.freeze(slot)
      size += bytes.length
      parcels.push({ slot, stamp, bytes })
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
    parcels: readonly SlotParcel[],
  ): Promise<Verdict> {
    const since = performance.now()
    for (let delay = 100; ; delay = Math.min(delay * 2, SlotTransfer.maxPoll)) {
      if (this.state.stopped) return 'abandoned'
      if (!this.state.link.members.has(to)) return 'lost'

      try {
        const answer = await this.state.link.request<SlotAnswer>(
          to,
          this.state.topic('holds'),
          key,
        )
        if (answer.process !== process) return 'lost'
        if (answer.taken === null && SlotTransfer.isDoubtful(answer, since)) {
          return 'lost'
        }

        if (answer.taken === null) return parcels.map((): boolean => false)
        if (SlotTransfer.isVerdict(answer.taken, parcels.length)) {
          return answer.taken
        }
      } catch (error) {
        if (error instanceof ShardStoppedError) return 'lost'
      }

      await Runtime.current.sleep(delay)
    }
  }

  /**
   * Whether a shard may have forgotten a move it says never arrived
   * @param answer what it said
   * @param since clock time the move was offered
   */
  private static isDoubtful(answer: SlotAnswer, since: number): boolean {
    if (answer.sure === true) return false

    return performance.now() - since > SlotTransfer.keepAnswers / 2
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
      if (parcel === undefined || this.state.held[parcel.slot] !== 2) continue

      const slot = parcel.slot
      if (verdict !== 'lost' && verdict[index] !== true) {
        this.backoff.refuse(slot, to, performance.now())
        this.state.restore(slot)
        continue
      }

      this.backoff.clear(slot)
      if (verdict === 'lost') {
        this.state.dropMoved(slot, parcel.stamp)
        continue
      }

      this.state.releaseMoved(slot, parcel.stamp, to)
    }

    if (verdict === 'lost') {
      this.state.logger.warn(
        { to, slots: parcels.length },
        'Slots were lost in a move',
      )
    }
  }

  /**
   * Stores a keyed entry within the map cap
   * @param map target map
   * @param key entry key
   * @param value entry value
   */
  private remember<T>(map: Map<string, T>, key: string, value: T): void {
    if (!map.has(key) && map.size >= SlotTransfer.maxTracked) {
      const oldest = map.keys().next().value
      if (oldest !== undefined) this.forget(oldest)
      if (oldest !== undefined) map.delete(oldest)
    }

    map.set(key, value)
  }

  /**
   * Drops the receipt of an old move and notes that it's gone
   * @param key names the move
   */
  private forget(key: string): void {
    if (!this.taken.delete(key)) return

    const [sender, sequence] = SlotTransfer.partsOf(key)
    const known = this.forgotten.get(sender) ?? 0
    this.forgotten.delete(sender)
    this.forgotten.set(sender, Math.max(known, sequence))
    if (this.forgotten.size <= SlotTransfer.maxTracked) return

    const oldest = this.forgotten.keys().next().value
    if (oldest !== undefined) this.forgotten.delete(oldest)
  }

  /**
   * Whether the receipt of a move may be gone by now
   * @param key names the move
   */
  private isForgotten(key: string): boolean {
    const [sender, sequence] = SlotTransfer.partsOf(key)

    return sequence <= (this.forgotten.get(sender) ?? 0)
  }

  /**
   * The sender's process and move number in a key
   * @param key names the move
   */
  private static partsOf(key: string): readonly [string, number] {
    const at = key.lastIndexOf(':')

    return [key.slice(0, at), Number(key.slice(at + 1))]
  }

  /**
   * Takes one slot of a move, false to turn it down
   * @param parcel the slot and its contents
   * @param from the shard handing it over
   */
  private take(parcel: unknown, from: number): boolean {
    if (typeof parcel !== 'object' || parcel === null) return false

    const { slot, stamp, bytes } = parcel as Partial<SlotParcel>
    if (!SlotTable.isSlot(slot) || !(bytes instanceof Uint8Array)) return false
    if (typeof stamp !== 'number' || !Number.isInteger(stamp)) return false
    if (this.state.held[slot] === 2 || this.spokenFor(slot, from)) return false
    if (
      this.state.held[slot] === 1 &&
      this.state.clash(slot, from, stamp - 1)
    ) {
      return true
    }

    try {
      this.state.mover.unpack(slot, bytes, from)
    } catch (err) {
      if (!this.unwanted.has(slot)) {
        this.state.logger.warn({ err, slot, from }, 'Slot was turned down')
      }

      this.unwanted.add(slot)
      return false
    }

    this.unwanted.delete(slot)
    this.state.receive(slot, stamp)
    this.survey.clearReservation(slot)
    return true
  }

  /**
   * Whether a slot is promised elsewhere, or would only have to leave again
   * @param slot the slot
   * @param from the shard handing it over
   */
  private spokenFor(slot: number, from: number): boolean {
    const promised = this.survey.promisedTo(slot, performance.now())
    if (promised !== null && promised !== from) return true

    const self = this.state.link.id
    return (
      this.state.draining.has(self) && this.state.table.targets[slot] !== self
    )
  }
}
