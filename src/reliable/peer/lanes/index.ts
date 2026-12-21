import { ByteBuf } from '../../../buffer/bytes/index.ts'
import { BufferText } from '../../../buffer/text/index.ts'
import { SendQueueFullError } from '../../full/index.ts'
import { Lane, type LaneLimits, type LaneOptions } from '../../lane/index.ts'
import { dataHeaderSize, messageHeaderSize } from '../../packet/index.ts'
import type { PeerOptions } from '../options/index.ts'

/**
 * Lane collection, send priority ordering and outbound fragmentation for one peer
 * @class
 */
export class LaneSet {
  /**
   * Send and receive state per lane
   */
  public readonly all: readonly Lane[]

  /**
   * Lanes ordered by descending packing priority
   */
  public readonly sendOrder: readonly Lane[]

  /**
   * Biggest payload one message can carry
   */
  public readonly payloadSize: number

  /**
   * Most fragments one message can be cut into
   */
  public readonly maxFragments: number

  /**
   * Biggest message after joining fragments
   */
  private readonly maxMessageSize: number

  /**
   * Reliable messages allowed in flight per lane
   */
  private readonly window: number

  /**
   * Default queued bytes cap per lane
   */
  private readonly maxQueuedBytes: number

  /**
   * Builds and orders every lane from peer options
   * @param options settings from the handler
   */
  public constructor(options: PeerOptions) {
    this.payloadSize = options.mtu - dataHeaderSize - messageHeaderSize
    this.maxFragments = Math.ceil(options.maxMessageSize / this.payloadSize)
    this.maxMessageSize = options.maxMessageSize
    this.maxQueuedBytes = options.maxQueuedBytes
    this.window = options.window

    const limits: LaneLimits = {
      window: options.window,
      maxMessageSize: options.maxMessageSize,
      maxHeldBytes: (options.window + this.maxFragments) * options.mtu,
    }
    const lanes = options.lanes.map(
      (lane: LaneOptions): Lane => new Lane(lane, limits),
    )

    this.all = lanes
    this.sendOrder = LaneSet.orderLanes(lanes)
  }

  /**
   * Validates and enqueues a message onto a lane
   * @param lane lane number
   * @param content the bytes, don't change them afterwards
   * @param closed whether the peer is closed or closing
   */
  public enqueue(
    lane: number,
    content: ByteBuf | Uint8Array | string,
    closed: boolean,
  ): void {
    const bytes = LaneSet.bytesOf(content)
    const target = this.all[lane]
    if (target === undefined) throw new RangeError('Lane is unknown')
    const refusal = this.refusal(target, bytes, closed)
    if (refusal !== null) throw refusal

    if (bytes.length <= this.payloadSize || !target.reliable) {
      target.enqueueOne(lane, bytes)
    } else {
      target.enqueue(lane, this.split(bytes))
    }
  }

  /**
   * Most reliable messages every lane together can have unacked
   */
  public get maxInFlight(): number {
    let total = 0
    for (const lane of this.all) if (lane.reliable) total += this.window

    return total
  }

  /**
   * Whether nothing is waiting to go out or be acked
   */
  public isIdle(): boolean {
    for (const lane of this.all) {
      if (lane.waiting > 0 || lane.flights > 0) return false
    }

    return true
  }

  /**
   * Whether any lane has a waiting message
   */
  public hasWaiting(): boolean {
    for (const lane of this.all) if (lane.waiting > 0) return true

    return false
  }

  /**
   * Whether any lane can immediately emit a waiting message
   * @param limit congestion window cap
   * @param open whether flight bytes remain below the flight limit
   */
  public hasReady(limit: number, open: boolean): boolean {
    for (const lane of this.all) {
      if (lane.waiting === 0) continue
      if (!lane.reliable || (open && lane.hasRoom(limit))) return true
    }

    return false
  }

  /**
   * Total waiting messages across all lanes
   */
  public queued(): number {
    let total = 0
    for (const lane of this.all) total += lane.waiting

    return total
  }

  /**
   * Total reliable messages awaiting an ack across all lanes
   */
  public inFlight(): number {
    let total = 0
    for (const lane of this.all) total += lane.flights

    return total
  }

  /**
   * Sorts lanes by descending priority while preserving index order for ties
   * @param lanes peer lanes in index order
   */
  private static orderLanes(lanes: readonly Lane[]): readonly Lane[] {
    let ordered = true
    for (let index = 1; index < lanes.length; index++) {
      if ((lanes[index]?.priority ?? 0) > (lanes[index - 1]?.priority ?? 0)) {
        ordered = false
        break
      }
    }

    if (ordered) return lanes

    return lanes
      .map((lane: Lane, index: number): readonly [Lane, number] => [
        lane,
        index,
      ])
      .sort(
        (
          first: readonly [Lane, number],
          second: readonly [Lane, number],
        ): number => {
          const diff = second[0].priority - first[0].priority
          return diff !== 0 ? diff : first[1] - second[1]
        },
      )
      .map((entry: readonly [Lane, number]): Lane => entry[0])
  }

  /**
   * Why a send can't go ahead, or null
   * @param lane the target lane
   * @param bytes the message
   * @param closed whether the peer is closed or closing
   */
  private refusal(
    lane: Lane,
    bytes: Uint8Array,
    closed: boolean,
  ): RangeError | null {
    if (closed) return new RangeError('Peer is closed')
    if (
      bytes.length > this.maxMessageSize ||
      (!lane.reliable && bytes.length > this.payloadSize)
    ) {
      return new RangeError('Message is too large')
    }

    const pieces =
      bytes.length <= this.payloadSize
        ? 1
        : Math.ceil(bytes.length / this.payloadSize)
    const cost = bytes.length + pieces * Lane.messageOverhead
    const maxQueued = lane.maxQueuedBytes ?? this.maxQueuedBytes
    return lane.queuedBytes + cost > maxQueued ? new SendQueueFullError() : null
  }

  /**
   * Cuts a message into pieces that fit a packet
   * @param bytes the message
   */
  private split(bytes: Uint8Array): Uint8Array[] {
    if (bytes.length <= this.payloadSize) return [bytes]

    const pieces: Uint8Array[] = []
    for (let start = 0; start < bytes.length; start += this.payloadSize) {
      pieces.push(bytes.subarray(start, start + this.payloadSize))
    }

    return pieces
  }

  /**
   * Turns whatever came in into bytes
   * @param content a ByteBuf, bytes or a string
   */
  private static bytesOf(content: ByteBuf | Uint8Array | string): Uint8Array {
    if (content instanceof ByteBuf) return content.toUint8Array()
    if (typeof content === 'string') return BufferText.shared.encode(content)

    return content
  }
}
