import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import type { Deliver } from '../deliver/index.ts'
import { LaneRing } from '../ring/index.ts'

/**
 * A fragment waiting on the rest
 */
export type LanePiece = {
  /**
   * Position in its message
   */
  readonly index: number

  /**
   * Fragments in the whole message
   */
  readonly count: number

  /**
   * The bytes
   */
  readonly payload: Uint8Array
}

/**
 * Reorder buffer and fragment assembler for reliable-ordered lanes
 * @class
 */
export class OrderedReceiver {
  /**
   * Initial ring capacity
   */
  private static readonly startSize: number = 16

  /**
   * Id due for delivery next
   */
  private nextDeliver: number

  /**
   * Early arrivals in a ring by id
   */
  private held: (LanePiece | undefined)[]

  /**
   * Held run length from nextDeliver
   */
  private ready: number

  /**
   * Entries currently stored in held
   */
  private heldCount: number

  /**
   * Bytes held in unfinished fragments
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
   * Most bytes held at once
   */
  private readonly maxHeldBytes: number

  /**
   * Fresh reorder state for one ordered lane
   * @param window receive window size
   * @param maxMessageSize biggest assembled message in bytes
   * @param maxHeldBytes memory cap for buffered arrivals
   */
  public constructor(
    window: number,
    maxMessageSize: number,
    maxHeldBytes: number,
  ) {
    const size = Math.min(OrderedReceiver.startSize, window)

    this.nextDeliver = 0
    this.held = new Array<LanePiece | undefined>(
      LaneRing.shared.size(size),
    ).fill(undefined)
    this.ready = 0
    this.heldCount = 0
    this.heldBytes = 0
    this.window = window
    this.maxMessageSize = maxMessageSize
    this.maxHeldBytes = maxHeldBytes
  }

  /**
   * Delivers arrivals in order, false if refused
   * @param id its id
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload backing byte array
   * @param deliver gets each message in order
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
    if (length > this.maxMessageSize) return false

    const ahead = (id - this.nextDeliver) & 0xffff
    if (ahead >= 0x8000) return true
    if (ahead >= this.window) return false
    if (ahead >= this.held.length) {
      this.held = LaneRing.shared.widen<LanePiece>(
        this.held,
        this.nextDeliver,
        ahead,
      )
    } else if (this.held[id & (this.held.length - 1)] !== undefined) {
      return true
    }

    if (ahead === 0 && count === 1 && index === 0) {
      deliver(payload, offset, length)
      this.nextDeliver = (this.nextDeliver + 1) & 0xffff
      if (this.heldCount > 0) this.release(deliver)
      return true
    }

    if (this.heldBytes + length > this.maxHeldBytes) return false

    const slot = id & (this.held.length - 1)
    this.held[slot] = {
      index,
      count,
      payload: RuntimeBytesHelper.copyOf(payload, offset, offset + length),
    }
    this.heldBytes += length
    this.heldCount += 1
    if (ahead !== this.ready) return true

    this.release(deliver)
    return true
  }

  /**
   * Delivers whatever's ready, in order
   * @param deliver gets each message in order
   */
  private release(deliver: Deliver): void {
    const held = this.held
    const mask = held.length - 1
    let ready = this.ready
    while (
      ready <= mask &&
      held[(this.nextDeliver + ready) & mask] !== undefined
    ) {
      ready += 1
    }

    while (ready > 0) {
      const first = this.nextDeliver
      const head = held[first & mask]
      if (head === undefined) break
      if (head.index !== 0) {
        held[first & mask] = undefined
        this.heldCount -= 1
        this.heldBytes -= head.payload.length
        this.nextDeliver = (first + 1) & 0xffff
        ready -= 1
        continue
      }

      if (head.count > ready) break
      if (head.count === 1) {
        held[first & mask] = undefined
        this.heldCount -= 1
        this.heldBytes -= head.payload.length
        this.nextDeliver = (first + 1) & 0xffff
        ready -= 1
        deliver(head.payload, 0, head.payload.length)
        continue
      }

      const pieces: LanePiece[] = []
      let total = 0
      let valid = true
      for (let offset = 0; offset < head.count; offset++) {
        const piece = held[(first + offset) & mask]
        if (piece?.index !== offset || piece.count !== head.count) {
          valid = false
          break
        }

        total += piece.payload.length
        pieces.push(piece)
      }

      if (!valid) {
        held[first & mask] = undefined
        this.heldCount -= 1
        this.heldBytes -= head.payload.length
        this.nextDeliver = (first + 1) & 0xffff
        ready -= 1
        continue
      }

      for (let offset = 0; offset < head.count; offset++) {
        held[(first + offset) & mask] = undefined
      }

      this.heldCount -= head.count
      this.heldBytes -= total
      this.nextDeliver = (first + head.count) & 0xffff
      ready -= head.count
      if (total <= this.maxMessageSize) {
        const whole = OrderedReceiver.join(pieces)
        deliver(whole, 0, whole.length)
      }
    }

    this.ready = ready
  }

  /**
   * Glues fragments back together in order
   * @param pieces every fragment of one message, sorted
   */
  private static join(pieces: readonly LanePiece[]): Uint8Array {
    let size = 0
    for (const piece of pieces) size += piece.payload.length

    const whole = new Uint8Array(size)
    let offset = 0
    for (const piece of pieces) {
      whole.set(piece.payload, offset)
      offset += piece.payload.length
    }

    return whole
  }
}
