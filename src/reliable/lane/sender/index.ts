import type { Outgoing } from '../outgoing/index.ts'
import { messageOverhead } from '../overhead/index.ts'
import { LaneRing } from '../ring/index.ts'
import { OutgoingSlot } from '../slot/index.ts'

/**
 * Send queue, in-flight window and entry pool for one lane
 * @class
 */
export class LaneSender {
  /**
   * Slots a ring starts with
   */
  private static readonly startSize: number = 16

  /**
   * Empty payload placeholder for recycled outgoing entries
   */
  private static readonly empty: Uint8Array = new Uint8Array(0)

  /**
   * Maximum pooled outgoing entries kept per lane
   */
  private static readonly poolLimit: number = 1024

  /**
   * Bytes sitting in queue and inFlight, overhead included
   */
  public queuedBytes: number

  /**
   * Waiting to go out in a power-of-two ring buffer
   */
  private queue: (Outgoing | undefined)[]

  /**
   * Where the oldest waiting message sits in queue
   */
  private first: number

  /**
   * Messages currently waiting in queue
   */
  private waitingCount: number

  /**
   * Unacked messages in a ring by id
   */
  private inFlight: (Outgoing | undefined)[]

  /**
   * Slots of inFlight in use
   */
  private flightCount: number

  /**
   * Next id to hand out
   */
  private nextId: number

  /**
   * Recycled outgoing message slots waiting for reuse
   */
  private readonly pool: OutgoingSlot[]

  /**
   * Furthest ahead an id may be in flight
   */
  private readonly window: number

  /**
   * Oldest id still waiting for an ack
   */
  private oldest: number

  /**
   * First id of the message oldest belongs to
   */
  private origin: number

  /**
   * Next id to go in flight
   */
  private launched: number

  /**
   * Fresh send state for one lane
   * @param reliable whether messages stay in flight for acks
   * @param window maximum ids allowed in flight at once
   */
  public constructor(reliable: boolean, window: number) {
    const size = reliable ? Math.min(LaneSender.startSize, window) : 1

    this.queue = new Array<Outgoing | undefined>(LaneSender.startSize).fill(
      undefined,
    )
    this.first = 0
    this.waitingCount = 0
    this.flightCount = 0
    this.inFlight = new Array<Outgoing | undefined>(
      LaneRing.shared.size(size),
    ).fill(undefined)
    this.queuedBytes = 0
    this.nextId = 0
    this.pool = []
    this.window = window
    this.oldest = 0
    this.origin = 0
    this.launched = 0
  }

  /**
   * Messages waiting to go out
   */
  public get waiting(): number {
    return this.waitingCount
  }

  /**
   * Oldest message waiting to go out, or undefined
   */
  public peek(): Outgoing | undefined {
    return this.waitingCount === 0 ? undefined : this.queue[this.first]
  }

  /**
   * Takes the oldest waiting message off the queue
   */
  public dequeue(): void {
    if (this.waitingCount === 0) return

    this.queue[this.first] = undefined
    this.first = (this.first + 1) & (this.queue.length - 1)
    this.waitingCount -= 1
  }

  /**
   * Stops counting a message that left for good toward the queued bytes
   * @param message one that went out unreliably or was acked
   */
  public retire(message: Outgoing): void {
    this.queuedBytes -= message.payload.length + messageOverhead
  }

  /**
   * Messages still waiting on an ack
   */
  public get flights(): number {
    return this.flightCount
  }

  /**
   * Id of the oldest message still waiting for an ack
   */
  public get flightStart(): number {
    return this.oldest
  }

  /**
   * Id one past the newest message in flight
   */
  public get flightEnd(): number {
    return this.launched
  }

  /**
   * Message in flight under an id, or undefined
   * @param id lane id
   */
  public flying(id: number): Outgoing | undefined {
    const message = this.inFlight[id & (this.inFlight.length - 1)]

    return message?.id === id ? message : undefined
  }

  /**
   * Whether another message fits in the send window
   * @param limit congestion window cap
   */
  public hasRoom(limit: number): boolean {
    const launched = this.launched

    return (
      ((launched - this.oldest) & 0xffff) < limit &&
      ((launched - this.origin) & 0xffff) < this.window
    )
  }

  /**
   * Moves a queued message into flight
   * @param message the next one in the queue
   */
  public launch(message: Outgoing): void {
    if (this.oldest === this.launched) {
      this.oldest = message.id
      this.origin = (message.id - message.index) & 0xffff
    }

    const ahead = (message.id - this.oldest) & 0xffff
    if (ahead >= this.inFlight.length) {
      this.inFlight = LaneRing.shared.widen<Outgoing>(
        this.inFlight,
        this.oldest,
        ahead,
      )
    }

    this.inFlight[message.id & (this.inFlight.length - 1)] = message
    this.flightCount += 1
    this.launched = (message.id + 1) & 0xffff
  }

  /**
   * Returns a finished outgoing entry to the lane pool
   * @param message outgoing entry no longer referenced anywhere
   */
  public recycle(message: Outgoing): void {
    if (
      !(message instanceof OutgoingSlot) ||
      this.pool.length >= LaneSender.poolLimit
    ) {
      return
    }

    message.payload = LaneSender.empty
    this.pool.push(message)
  }

  /**
   * Queues a single unfragmented message
   * @param lane this lane's number
   * @param payload the message bytes
   */
  public enqueueOne(lane: number, payload: Uint8Array): void {
    this.pushQueue(this.acquire(lane, this.nextId, 0, 1, payload))
    this.nextId = (this.nextId + 1) & 0xffff
    this.queuedBytes += payload.length + messageOverhead
  }

  /**
   * Queues a message, already cut into fragments if it needed it
   * @param lane this lane's number
   * @param pieces the message, one piece unless it was fragmented
   */
  public enqueue(lane: number, pieces: readonly Uint8Array[]): void {
    const count = pieces.length

    for (let index = 0; index < count; index++) {
      const payload = pieces[index] ?? new Uint8Array(0)
      this.pushQueue(
        this.acquire(
          lane,
          this.nextId,
          count === 1 ? 0 : index,
          count,
          payload,
        ),
      )
      this.nextId = (this.nextId + 1) & 0xffff
      this.queuedBytes += payload.length + messageOverhead
    }
  }

  /**
   * Drops an acked message, false for a repeat
   * @param message the acked message
   */
  public acknowledge(message: Outgoing): boolean {
    if (message.acked) return false
    message.acked = true

    const mask = this.inFlight.length - 1
    this.inFlight[message.id & mask] = undefined
    this.flightCount -= 1
    this.retire(message)
    if (message.id !== this.oldest) return true

    let head: Outgoing | undefined
    while (this.oldest !== this.launched && head === undefined) {
      this.oldest = (this.oldest + 1) & 0xffff
      head = this.inFlight[this.oldest & mask]
    }

    this.origin = (this.oldest - (head?.index ?? 0)) & 0xffff
    return true
  }

  /**
   * Appends a message to the send ring
   * @param message outgoing entry
   */
  private pushQueue(message: Outgoing): void {
    let queue = this.queue
    if (this.waitingCount === queue.length) {
      const grown = new Array<Outgoing | undefined>(queue.length * 2).fill(
        undefined,
      )
      const mask = queue.length - 1
      for (let index = 0; index < this.waitingCount; index++) {
        grown[index] = queue[(this.first + index) & mask]
      }

      this.queue = grown
      this.first = 0
      queue = grown
    }

    queue[(this.first + this.waitingCount) & (queue.length - 1)] = message
    this.waitingCount += 1
  }

  /**
   * Takes a pooled outgoing slot or builds a fresh one
   * @param lane this lane's number
   * @param id its id on that lane
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload the bytes
   */
  private acquire(
    lane: number,
    id: number,
    index: number,
    count: number,
    payload: Uint8Array,
  ): OutgoingSlot {
    const pooled = this.pool.pop()
    if (pooled !== undefined) {
      pooled.lane = lane
      pooled.id = id
      pooled.index = index
      pooled.count = count
      pooled.payload = payload
      pooled.lastSent = Number.NEGATIVE_INFINITY
      pooled.sends = 0
      pooled.acked = false
      return pooled
    }

    return new OutgoingSlot(lane, id, index, count, payload)
  }
}
