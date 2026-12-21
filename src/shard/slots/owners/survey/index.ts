import { ShardStoppedError } from '../../../link/error/stopped/index.ts'
import { SlotTable } from '../../table/index.ts'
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
    this.surveying = false
  }

  /**
   * Notes a change of members
   */
  public noteChange(): void {
    this.stableSince = performance.now()
  }

  /**
   * Delays adoption past a departed shard's grace window
   * @param grace milliseconds the departed shard may still serve
   */
  public noteLeave(grace: number): void {
    this.quietUntil = Math.max(this.quietUntil, performance.now() + grace)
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
      for (const slot of free) {
        if (
          this.state.held[slot] !== 0 ||
          this.isPromised(slot, performance.now())
        ) {
          continue
        }

        if (this.state.table.targets[slot] !== self) continue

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
   * Which of the asked slots this shard holds or has a better claim to
   * @param data the slots another shard wants
   * @param from the shard asking
   */
  public claims(data: unknown, from: number): number[] {
    if (!Array.isArray(data)) return []

    const self = this.state.link.id
    const now = performance.now()
    const keen = !this.state.stopped && !this.state.draining.has(self)
    const held: number[] = []
    for (const slot of data) {
      if (!SlotTable.isSlot(slot)) continue

      const mine = this.state.held[slot] !== 0 || this.state.moving.has(slot)
      const first =
        keen && this.state.table.targets[slot] === self && self < from
      if (mine || first) {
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
    for (const slot of [...this.reserved.keys()]) this.isPromised(slot, now)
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
    if (reservation.until > now && this.state.link.has(reservation.shard)) {
      return true
    }

    this.reserved.delete(slot)
    return false
  }

  /**
   * Asks every other shard which slots it holds, giving the free ones or null
   * @param wanted the slots
   */
  private async ask(wanted: readonly number[]): Promise<number[] | null> {
    const answers = await Promise.allSettled(
      this.state
        .others()
        .map((shard: number): Promise<number[]> =>
          this.state.link.request<number[]>(
            shard,
            this.state.topic('claims'),
            wanted,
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
