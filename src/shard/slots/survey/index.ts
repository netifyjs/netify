import { ShardStoppedError } from '../../link/error/stopped/index.ts'
import { SlotTable } from '../table/index.ts'
import type { SlotState } from '../state/index.ts'

/**
 * A free slot promised to another shard
 */
type Reservation = {
  /**
   * The shard it's promised to
   */
  readonly shard: number

  /**
   * Expiry clock time in milliseconds
   */
  readonly until: number
}

/**
 * Discovers unowned slots and coordinates free-slot claims across shards
 * @class
 */
export class SlotSurvey {
  /**
   * Milliseconds between looks for free slots
   */
  private static readonly surveyEvery: number = 1000

  /**
   * Milliseconds a free slot stays promised
   */
  private static readonly reserveFor: number = 10000

  /**
   * First link protocol whose shards vouch for slots that moved on
   */
  private static readonly vouchesSince: number = 6

  /**
   * Shared slot ownership ledger
   */
  private readonly state: SlotState

  /**
   * Milliseconds the cluster must hold still before free slots are taken
   */
  private readonly settle: number

  /**
   * Free slots promised to other shards
   */
  private readonly reserved: Map<number, Reservation>

  /**
   * Clock time the members last changed
   */
  private stableSince: number

  /**
   * Clock time free slots wait for after a shard leaves
   */
  private quietUntil: number

  /**
   * Clock time free slots were last looked for
   */
  private lastSurvey: number

  /**
   * Slots the last look found free
   */
  private free: Set<number>

  /**
   * Whether a look for free slots is running
   */
  private surveying: boolean

  /**
   * @param state shared slot ownership ledger
   * @param settle milliseconds to wait after membership changes
   */
  public constructor(state: SlotState, settle: number) {
    this.state = state
    this.settle = settle
    this.reserved = new Map<number, Reservation>()
    this.stableSince = performance.now()
    this.quietUntil = 0
    this.lastSurvey = -Infinity
    this.free = new Set<number>()
    this.surveying = false
  }

  /**
   * Notes a change of members
   */
  public noteChange(): void {
    this.stableSince = performance.now()
    this.free.clear()
  }

  /**
   * Delays adoption past a departed shard's grace window
   * @param shard the departed shard
   * @param grace milliseconds it may still serve
   */
  public noteLeave(shard: number, grace: number): void {
    this.quietUntil = Math.max(this.quietUntil, performance.now() + grace)
    for (const [slot, reservation] of [...this.reserved]) {
      if (reservation.shard === shard) this.reserved.delete(slot)
    }
  }

  /**
   * Clears any reservation held on a slot now owned here
   * @param slot the slot
   */
  public clearReservation(slot: number): void {
    this.reserved.delete(slot)
  }

  /**
   * Whether it's time to look for free slots
   * @param now the clock
   */
  public shouldRun(now: number): boolean {
    if (this.surveying) return false
    if (this.state.draining.has(this.state.link.id)) return false
    if (now - this.stableSince < this.settle) return false
    if (now < this.quietUntil) return false

    return now - this.lastSurvey >= SlotSurvey.surveyEvery
  }

  /**
   * Takes free slots meant for this shard once no other shard claims them
   * @param now the clock
   */
  public async run(now: number): Promise<void> {
    const wanted = this.wanted(now)
    if (wanted.length === 0) return

    const stamps = this.state.table.stamps.slice()

    this.surveying = true
    this.lastSurvey = now
    const since = this.stableSince
    try {
      const free = await this.ask(wanted)
      if (free === null || this.state.stopped || this.stableSince !== since) {
        return
      }

      const adopted: number[] = []
      const self = this.state.link.id
      const answered = performance.now()
      if (answered - now > SlotSurvey.reserveFor / 2) return

      const seen = this.free
      this.free = new Set<number>(free)
      const isUnsure = this.hasOlder()
      for (const slot of free) {
        if (isUnsure && !seen.has(slot)) continue
        if (this.state.held[slot] !== 0) continue
        if (this.promisedTo(slot, answered) !== null) continue
        if (this.state.table.targets[slot] !== self) continue
        if (this.state.table.stamps[slot] !== stamps[slot]) continue

        const stamp = this.state.adoptFree(slot)
        this.reserved.delete(slot)
        adopted.push(slot, self, stamp)
      }

      if (adopted.length > 0) this.state.announce(adopted)
    } finally {
      this.surveying = false
    }
  }

  /**
   * Which of the asked slots aren't free as far as this shard can tell
   * @param data the slots another shard wants
   * @param from the shard asking
   */
  public claims(data: unknown, from: number): number[] {
    if (!Array.isArray(data)) return []

    const now = performance.now()
    const members = SlotSurvey.membersIn(data)
    if (now < this.quietUntil || this.outranks(members)) {
      return data.filter((slot: unknown): slot is number =>
        SlotTable.isSlot(slot),
      )
    }

    const held: number[] = []
    for (const slot of data) {
      if (!SlotTable.isSlot(slot)) continue

      const promised = this.promisedTo(slot, now)
      if (
        this.claimed(slot, from) ||
        (promised !== null && promised !== from) ||
        (members === null && this.passedOn(slot, from))
      ) {
        held.push(slot)
        continue
      }

      this.reserved.set(slot, {
        shard: from,
        until: now + SlotSurvey.reserveFor,
      })
    }

    return held
  }

  /**
   * Forgets expired slot reservations
   * @param now the clock
   */
  public prune(now: number): void {
    for (const slot of [...this.reserved.keys()]) this.promisedTo(slot, now)
  }

  /**
   * The shard a free slot is promised to, or null
   * @param slot the slot
   * @param now the clock
   */
  public promisedTo(slot: number, now: number): number | null {
    const reservation = this.reserved.get(slot)
    if (reservation === undefined) return null
    if (reservation.until > now) return reservation.shard

    this.reserved.delete(slot)
    return null
  }

  /**
   * Whether this shard has a slot, or goes before another shard for it
   * @param slot the slot
   * @param from the other shard
   */
  private claimed(slot: number, from: number): boolean {
    if (this.state.held[slot] !== 0 || this.state.moving.has(slot)) return true

    const self = this.state.link.id
    if (this.state.stopped || this.state.draining.has(self)) return false

    return this.state.table.targets[slot] === self && self < from
  }

  /**
   * Whether a slot was last seen on a third shard that's still around
   * @param slot the slot
   * @param from the shard asking
   */
  private passedOn(slot: number, from: number): boolean {
    const owner = this.state.ownerOfSlot(slot)

    return owner !== null && owner !== from
  }

  /**
   * Whether this shard knows members the asking one hasn't heard of
   * @param members what the asking shard sees, or null
   */
  private outranks(members: readonly number[] | null): boolean {
    if (members === null) return false

    const seen = new Set<number>(members)
    return this.state.link.members.ids.some(
      (shard: number): boolean => !seen.has(shard),
    )
  }

  /**
   * The members an asking shard listed after the slots, or null
   * @param data what it sent
   */
  private static membersIn(data: readonly unknown[]): readonly number[] | null {
    const view: unknown = data[data.length - 1]
    if (typeof view !== 'object' || view === null) return null
    if (!('members' in view) || !Array.isArray(view.members)) return null

    return view.members as readonly number[]
  }

  /**
   * Whether some shard can't vouch for slots that moved on
   */
  private hasOlder(): boolean {
    const link = this.state.link

    return this.state.others().some((shard: number): boolean => {
      const version = link.members.versionOf(shard)
      return version !== null && version < SlotSurvey.vouchesSince
    })
  }

  /**
   * Free slots that ought to live here
   * @param now the clock
   */
  private wanted(now: number): number[] {
    const self = this.state.link.id
    const wanted: number[] = []
    for (let slot = 0; slot < SlotTable.size; slot++) {
      if (
        this.state.held[slot] !== 0 ||
        this.state.table.targets[slot] !== self
      ) {
        continue
      }

      if (this.promisedTo(slot, now) === null) wanted.push(slot)
    }

    return wanted
  }

  /**
   * Asks every other shard which slots it holds, giving the free ones or null
   * @param wanted the slots
   */
  private async ask(wanted: readonly number[]): Promise<number[] | null> {
    const question = [...wanted, { members: this.state.link.members.ids }]
    const answers = await Promise.allSettled(
      this.state
        .others()
        .map((shard: number): Promise<number[]> =>
          this.state.link.request<number[]>(
            shard,
            this.state.topic('claims'),
            question,
          ),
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
        this.state.logger.debug({ err: reason }, 'Slot survey is waiting')
        return null
      }
    }

    return wanted.filter((slot: number): boolean => !claimed.has(slot))
  }
}
