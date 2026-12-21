import { isNewer } from '../../packet/index.ts'
import type { Deliver } from '../deliver/index.ts'
import type { Delivery } from '../delivery/index.ts'
import { OrderedReceiver } from '../ordered/index.ts'
import type { Outgoing } from '../outgoing/index.ts'
import { messageOverhead } from '../overhead/index.ts'
import { LaneSender } from '../sender/index.ts'
import { UnorderedReceiver } from '../unordered/index.ts'

/**
 * Caps on what a lane holds
 */
export type LaneLimits = {
  /**
   * Ids that can be in flight or held at once
   */
  readonly window: number

  /**
   * Biggest message after joining fragments
   */
  readonly maxMessageSize: number

  /**
   * Most bytes of unfinished messages
   */
  readonly maxHeldBytes: number
}

/**
 * Settings for one lane
 */
export type LaneOptions = {
  /**
   * Delivery guarantee for everything sent on this lane
   */
  readonly delivery: Delivery

  /**
   * Queue cap override in bytes for this lane
   */
  readonly maxQueuedBytes?: number

  /**
   * Resend cap override for this lane
   */
  readonly maxResends?: number

  /**
   * Outgoing packing priority, higher values pack first, 0 by default
   */
  readonly priority?: number
}

/**
 * One lane's send queue and receive state for one peer
 * @class
 */
export class Lane {
  /**
   * Bytes each queued message counts for on top of its payload
   */
  public static readonly messageOverhead: number = messageOverhead

  /**
   * Delivery guarantee
   */
  public readonly delivery: Delivery

  /**
   * True for the two reliable modes
   */
  public readonly reliable: boolean

  /**
   * Queue cap override for this lane, or null
   */
  public readonly maxQueuedBytes: number | null

  /**
   * Resend cap override for this lane, or null
   */
  public readonly maxResends: number | null

  /**
   * Packing priority for outgoing datagrams
   */
  public readonly priority: number

  /**
   * Send ring, in-flight window and slot pool
   */
  private readonly sender: LaneSender

  /**
   * Ordered delivery reorder buffer, or null
   */
  private readonly ordered: OrderedReceiver | null

  /**
   * Unordered delivery deduplicator and assembler, or null
   */
  private readonly unordered: UnorderedReceiver | null

  /**
   * Sequenced lanes, newest id delivered
   */
  private latest: number

  /**
   * Sequenced lanes, whether anything has arrived yet
   */
  private started: boolean

  /**
   * Fresh state for one lane
   * @param options delivery mode
   * @param limits window and memory caps
   */
  public constructor(options: LaneOptions, limits: LaneLimits) {
    this.delivery = options.delivery
    this.reliable =
      options.delivery === 'reliable-ordered' ||
      options.delivery === 'reliable-unordered'
    this.maxQueuedBytes = options.maxQueuedBytes ?? null
    this.maxResends = options.maxResends ?? null
    this.priority = options.priority ?? 0
    this.sender = new LaneSender(this.reliable, limits.window)
    this.ordered =
      options.delivery === 'reliable-ordered'
        ? new OrderedReceiver(
            limits.window,
            limits.maxMessageSize,
            limits.maxHeldBytes,
          )
        : null
    this.unordered =
      options.delivery === 'reliable-unordered'
        ? new UnorderedReceiver(
            limits.window,
            limits.maxMessageSize,
            limits.maxHeldBytes,
          )
        : null
    this.latest = 0
    this.started = false
  }

  /**
   * Bytes sitting in queue and inFlight, overhead included
   */
  public get queuedBytes(): number {
    return this.sender.queuedBytes
  }

  /**
   * Messages waiting to go out
   */
  public get waiting(): number {
    return this.sender.waiting
  }

  /**
   * Oldest message waiting to go out, or undefined
   */
  public peek(): Outgoing | undefined {
    return this.sender.peek()
  }

  /**
   * Takes the oldest waiting message off the queue
   */
  public dequeue(): void {
    this.sender.dequeue()
  }

  /**
   * Stops counting a message that left for good toward the queued bytes
   * @param message one that went out unreliably or was acked
   */
  public retire(message: Outgoing): void {
    this.sender.retire(message)
  }

  /**
   * Messages still waiting on an ack
   */
  public get flights(): number {
    return this.sender.flights
  }

  /**
   * Id of the oldest message still waiting for an ack
   */
  public get flightStart(): number {
    return this.sender.flightStart
  }

  /**
   * Id one past the newest message in flight
   */
  public get flightEnd(): number {
    return this.sender.flightEnd
  }

  /**
   * Message in flight under an id, or undefined
   * @param id lane id
   */
  public flying(id: number): Outgoing | undefined {
    return this.sender.flying(id)
  }

  /**
   * Whether another message fits in the send window
   * @param limit congestion window cap
   */
  public hasRoom(limit: number): boolean {
    return this.sender.hasRoom(limit)
  }

  /**
   * Moves a queued message into flight
   * @param message the next one in the queue
   */
  public launch(message: Outgoing): void {
    this.sender.launch(message)
  }

  /**
   * Returns a finished outgoing entry to the lane pool
   * @param message outgoing entry no longer referenced anywhere
   */
  public recycle(message: Outgoing): void {
    this.sender.recycle(message)
  }

  /**
   * Queues a single unfragmented message
   * @param lane this lane's number
   * @param payload the message bytes
   */
  public enqueueOne(lane: number, payload: Uint8Array): void {
    this.sender.enqueueOne(lane, payload)
  }

  /**
   * Queues a message, already cut into fragments if it needed it
   * @param lane this lane's number
   * @param pieces the message, one piece unless it was fragmented
   */
  public enqueue(lane: number, pieces: readonly Uint8Array[]): void {
    this.sender.enqueue(lane, pieces)
  }

  /**
   * Drops an acked message, false for a repeat
   * @param message the acked message
   */
  public acknowledge(message: Outgoing): boolean {
    return this.sender.acknowledge(message)
  }

  /**
   * Takes an arrival, false if refused
   * @param id its id on this lane
   * @param index fragment position
   * @param count fragments in the whole message
   * @param payload backing byte array holding the message
   * @param deliver gets each message that's ready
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
    switch (this.delivery) {
      case 'unreliable':
        deliver(payload, offset, length)
        return true
      case 'unreliable-sequenced':
        this.sequenced(id, payload, offset, length, deliver)
        return true
      case 'reliable-unordered':
        return (
          this.unordered?.receive(
            id,
            index,
            count,
            payload,
            deliver,
            offset,
            length,
          ) ?? false
        )
      case 'reliable-ordered':
        return (
          this.ordered?.receive(
            id,
            index,
            count,
            payload,
            deliver,
            offset,
            length,
          ) ?? false
        )
    }
  }

  /**
   * Keeps only the newest, older arrivals are dropped
   * @param id its id
   * @param payload backing byte array
   * @param offset start index inside payload
   * @param length message byte count
   * @param deliver gets it if it's the newest
   */
  private sequenced(
    id: number,
    payload: Uint8Array,
    offset: number,
    length: number,
    deliver: Deliver,
  ): void {
    if (this.started && !isNewer(id, this.latest)) return

    this.started = true
    this.latest = id
    deliver(payload, offset, length)
  }
}
