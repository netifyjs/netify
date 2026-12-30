import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import type { Deliver } from '../deliver/index.ts'
import { messageOverhead } from '../overhead/index.ts'
import { LaneRing } from '../ring/index.ts'

/**
 * A partly arrived unordered message
 */
export type UnorderedGroup = {
  /**
   * Fragments in the whole message
   */
  readonly count: number

  /**
   * Payloads by fragment position
   */
  readonly pieces: (Uint8Array | undefined)[]

  /**
   * How many have arrived
   */
  received: number

  /**
   * Bytes arrived so far
   */
  bytes: number

  /**
   * Memory accounted toward heldBytes
   */
  cost: number
}

/**
 * Deduplication window and fragment assembler for reliable-unordered lanes
 * @class
 */
export class UnorderedReceiver {
  /**
   * Initial ring capacity
   */
  private static readonly startSize: number = 16

  /**
   * Arrivals from floor on in a ring by id
   */
  private seen: Uint8Array

  /**
   * Oldest id that hasn't arrived
   */
  private floor: number

  /**
   * Unfinished messages by first id
   */
  private readonly groups: Map<number, UnorderedGroup>

  /**
   * Bytes sitting in groups
   */
  private heldBytes: number

  /**
   * Furthest ahead an id may sit
   */
  private readonly window: number

  /**
   * Biggest message after joining fragments
   */
  private readonly maxMessageSize: number

  /**
   * Most bytes groups may hold
   */
  private readonly maxHeldBytes: number

  /**
   * Fresh deduplication and assembly state for one unordered lane
   * @param window receive window size
   * @param maxMessageSize biggest assembled message in bytes
   * @param maxHeldBytes memory cap for unfinished groups
   */
  public constructor(
    window: number,
    maxMessageSize: number,
    maxHeldBytes: number,
  ) {
    const size = Math.min(UnorderedReceiver.startSize, window)

    this.seen = new Uint8Array(LaneRing.shared.size(size))
    this.floor = 0
    this.groups = new Map<number, UnorderedGroup>()
    this.heldBytes = 0
    this.window = window
    this.maxMessageSize = maxMessageSize
    this.maxHeldBytes = maxHeldBytes
  }

  /**
   * Delivers each message once, as soon as it's whole
   * @param id its id
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload backing byte array
   * @param deliver gets the whole message
   * @param offset start index inside payload
   * @param length message byte count
   */
  public receive(
    id: number,
    index: number,
    count: number,
    payload: Uint8Array,
    deliver: Deliver,
    offset = 0,
    length: number = payload.length,
  ): boolean {
    const ahead = (id - this.floor) & 0xffff
    if (ahead >= 0x8000) return true
    if (ahead >= this.window) return false
    if (ahead >= this.seen.length) this.widenSeen(ahead)
    else if (this.seen[id & (this.seen.length - 1)] === 1) return true

    if (count === 1) {
      this.mark(id)
      deliver(payload, offset, length)
      return true
    }

    if (length === 0) return false

    const base = (id - index) & 0xffff
    const behind = (this.floor - base) & 0xffff
    const existing = this.groups.get(base)
    if (behind >= this.window && behind < 0x8000) {
      if (existing !== undefined) {
        this.groups.delete(base)
        this.heldBytes -= existing.cost
      }

      return false
    }

    const fresh = existing === undefined
    if (fresh && this.groups.size >= this.window) {
      this.pruneGroups()
      if (this.groups.size >= this.window) return false
    }

    const group = existing ?? UnorderedReceiver.createGroup(count)
    const baseCost = fresh ? messageOverhead + count * 8 : 0
    const pieceCost = length + messageOverhead
    const cost = baseCost + pieceCost
    if (!this.fits(group, index, count, length, cost)) {
      if (this.heldBytes + cost <= this.maxHeldBytes) return false

      this.pruneGroups()
      if (!this.fits(group, index, count, length, cost)) return false
    }

    group.pieces[index] = RuntimeBytesHelper.copyOf(
      payload,
      offset,
      offset + length,
    )
    group.received += 1
    group.bytes += length
    group.cost += cost
    this.heldBytes += cost
    if (group.received < count) {
      if (fresh) this.groups.set(base, group)
      this.mark(id)
      return true
    }

    this.groups.delete(base)
    this.heldBytes -= group.cost
    this.mark(id)
    const whole = UnorderedReceiver.concat(group)
    deliver(whole, 0, whole.length)
    return true
  }

  /**
   * Drops incomplete unordered groups whose ids fell behind the receive window
   */
  private pruneGroups(): void {
    for (const [base, group] of this.groups) {
      const behind = (this.floor - base) & 0xffff
      if (behind >= this.window && behind < 0x8000) {
        this.groups.delete(base)
        this.heldBytes -= group.cost
      }
    }
  }

  /**
   * An empty group
   * @param count fragments in the whole message
   */
  private static createGroup(count: number): UnorderedGroup {
    return {
      count,
      pieces: new Array<Uint8Array | undefined>(count),
      received: 0,
      bytes: 0,
      cost: 0,
    }
  }

  /**
   * Whether a fragment fits its group
   * @param group the message it claims to be part of
   * @param index fragment position
   * @param count fragments it says the message has
   * @param size bytes it carries
   * @param cost memory overhead plus bytes
   */
  private fits(
    group: UnorderedGroup,
    index: number,
    count: number,
    size: number,
    cost: number,
  ): boolean {
    if (group.count !== count || group.pieces[index] !== undefined) return false
    if (group.bytes + size > this.maxMessageSize) return false

    return this.heldBytes + cost <= this.maxHeldBytes
  }

  /**
   * Marks an id arrived and moves floor up
   * @param id its id
   */
  private mark(id: number): void {
    const seen = this.seen
    const mask = seen.length - 1
    seen[id & mask] = 1

    let floor = this.floor
    const hasGroups = this.groups.size > 0
    while (seen[floor & mask] === 1) {
      seen[floor & mask] = 0
      floor = (floor + 1) & 0xffff
      if (hasGroups && this.groups.size > 0) {
        const expired = (floor - this.window - 1) & 0xffff
        const stale = this.groups.get(expired)
        if (stale !== undefined) {
          this.groups.delete(expired)
          this.heldBytes -= stale.cost
        }
      }
    }

    this.floor = floor
  }

  /**
   * Makes room in seen for an arrival further ahead
   * @param ahead how far past floor it sits
   */
  private widenSeen(ahead: number): void {
    const seen = this.seen
    const wider = new Uint8Array(LaneRing.shared.size(ahead + 1))
    for (let offset = 0; offset < seen.length; offset++) {
      const id = (this.floor + offset) & 0xffff
      wider[id & (wider.length - 1)] = seen[id & (seen.length - 1)] ?? 0
    }

    this.seen = wider
  }

  /**
   * Glues a finished group together
   * @param group every fragment of one message
   */
  private static concat(group: UnorderedGroup): Uint8Array {
    const whole = new Uint8Array(group.bytes)
    let offset = 0
    for (const piece of group.pieces) {
      if (piece === undefined) continue
      whole.set(piece, offset)
      offset += piece.length
    }

    return whole
  }
}
