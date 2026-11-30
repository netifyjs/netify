import { ByteBuf } from '../../buffer/index.ts'
import type { PacketCipher } from '../cipher/index.ts'
import type { PacketAddress } from '../../datagram/packet/index.ts'
import {
  Lane,
  type Deliver,
  type LaneLimits,
  type LaneOptions,
  type Outgoing,
} from '../lane/index.ts'
import { ReliableMessage } from '../message/index.ts'
import {
  PacketKind,
  ackFlag,
  dataHeaderSize,
  fragmentFlag,
  isNewer,
  messageHeaderSize,
} from '../packet/index.ts'

/**
 * Where a peer is in its life
 */
export type PeerState = 'connecting' | 'connected' | 'closed'

/**
 * Everything a peer needs to know, filled in by ReliableHandler
 */
export type PeerOptions = {
  /**
   * Where its packets go
   */
  readonly address: PacketAddress

  /**
   * Session id, or 0
   */
  readonly session: number

  /**
   * Random number the client picked for the handshake
   */
  readonly salt: number

  /**
   * Lane settings, the same on both ends
   */
  readonly lanes: readonly LaneOptions[]

  /**
   * Biggest packet we'll send
   */
  readonly mtu: number

  /**
   * Reliable messages in flight per lane
   */
  readonly window: number

  /**
   * Send an empty packet after this long without sending anything
   */
  readonly keepalive: number

  /**
   * Biggest message after joining fragments
   */
  readonly maxMessageSize: number

  /**
   * Bytes waiting to go out before send starts throwing
   */
  readonly maxQueuedBytes: number

  /**
   * Sends of one message before giving up
   */
  readonly maxResends: number

  /**
   * Shrink the window on loss and grow it back on acks
   */
  readonly congestion: boolean

  /**
   * Bytes per second we'll send it, 0 for no limit
   */
  readonly maxSendRate: number

  /**
   * Paces new sends to the path
   */
  readonly pacing: boolean
}

/**
 * Running counters for one peer
 */
export type PeerStats = {
  /**
   * Packets sent
   */
  packetsSent: number

  /**
   * Packets received
   */
  packetsReceived: number

  /**
   * Reliable messages sent again
   */
  resends: number

  /**
   * Bytes sent
   */
  bytesSent: number

  /**
   * Bytes received
   */
  bytesReceived: number
}

/**
 * Snapshot of one peer
 */
export type PeerSnapshot = Readonly<PeerStats> & {
  /**
   * Messages waiting to go out
   */
  readonly queued: number

  /**
   * Reliable messages awaiting an ack
   */
  readonly inFlight: number

  /**
   * Smoothed round trip in ms
   */
  readonly rtt: number

  /**
   * Reliable messages each lane may have in flight
   */
  readonly window: number

  /**
   * Bytes pacing allows in flight
   */
  readonly flightLimit: number
}

/**
 * What a peer made of a data packet
 */
export const Receipt = {
  /**
   * Read and counted for an ack
   */
  taken: 0,
  /**
   * Duplicate or stale
   */
  stale: 1,
  /**
   * Replayed sealed packet
   */
  replayed: 2,
  /**
   * Forged or malformed
   */
  malformed: 3,
  /**
   * Valid but its lane was full
   */
  refused: 4,
} as const

/**
 * One of the Receipt values
 */
export type ReceiptKind = (typeof Receipt)[keyof typeof Receipt]

/**
 * Sent packets remembered for acks, a power of two
 */
const ringSize = 1024

/**
 * Masks a sequence down to a ring slot
 */
const ringMask = ringSize - 1

/**
 * Longest resend wait in ms
 */
const maxTimeout = 1000

/**
 * Starting flight limit in packets
 */
const initialFlight = 32

/**
 * Lowest flight limit in packets
 */
const minFlight = 64

/**
 * Turns strings into bytes
 */
const encoder = new TextEncoder()

/**
 * One connection over reliable UDP, owned by a ReliableHandler
 * @class
 */
export class ReliablePeer {
  /**
   * Where its packets go
   */
  public readonly address: PacketAddress

  /**
   * Random number the client picked for the handshake
   */
  public readonly salt: number

  /**
   * Session id, every data packet has to carry it
   */
  public session: number

  /**
   * Where it is in its life
   */
  public state: PeerState

  /**
   * Running counters
   */
  public readonly stats: PeerStats

  /**
   * Last time it was heard from
   */
  public lastReceivedAt: number

  /**
   * Last time anything went to it
   */
  public lastSentAt: number

  /**
   * Whether a message ran out of resends
   */
  public failed: boolean

  /**
   * Set by close, the handler hangs up on the next pass
   */
  public closing: boolean

  /**
   * Your own data, the handler never touches it
   */
  public data: unknown

  /**
   * Seals and opens data packets, or null
   */
  public cipher: PacketCipher | null

  /**
   * Send and receive state per lane
   */
  private readonly lanes: Lane[]

  /**
   * Settings from the handler
   */
  private readonly options: PeerOptions

  /**
   * Tells the handler there's something to send
   */
  private readonly wake: (peer: ReliablePeer) => void

  /**
   * Biggest payload one message can carry
   */
  private readonly payloadSize: number

  /**
   * Most fragments one message can be cut into
   */
  private readonly maxFragments: number

  /**
   * Sequence for the next packet
   */
  private nextSequence: number

  /**
   * Sequence held in each sent slot, or -1
   */
  private readonly sentSequences: Int32Array

  /**
   * When each sent slot went out
   */
  private readonly sentTimes: Float64Array

  /**
   * Reliable messages each sent slot carried
   */
  private readonly sentMessages: (Outgoing[] | null)[]

  /**
   * Sequence held in each received slot, or -1
   */
  private readonly receivedSequences: Int32Array

  /**
   * Newest sequence we've had from it
   */
  private remoteSequence: number

  /**
   * Which of the 32 before remoteSequence we've had
   */
  private receivedBits: number

  /**
   * Whether we've had any data packet yet
   */
  private hasRemote: boolean

  /**
   * Whether it's owed an ack
   */
  private ackPending: boolean

  /**
   * Data packets since the last ack
   */
  private unacked: number

  /**
   * Reliable messages allowed in flight right now
   */
  private congestionWindow: number

  /**
   * Last time the window shrank
   */
  private lastCutAt: number

  /**
   * Unacked reliable bytes
   */
  private flightBytes: number

  /**
   * Flight limit in bytes
   */
  private flightLimit: number

  /**
   * Slow start threshold
   */
  private flightThreshold: number

  /**
   * Time of the last loss cut
   */
  private shrunkAt: number

  /**
   * Bytes left under the rate limit
   */
  private tokens: number

  /**
   * When tokens was last topped up
   */
  private refilledAt: number

  /**
   * Smoothed round trip in ms
   */
  private smoothed: number

  /**
   * Round trip variation in ms
   */
  private variation: number

  /**
   * Whether there's a round trip sample yet
   */
  private sampled: boolean

  /**
   * How long before an unacked message goes again
   */
  private timeout: number

  /**
   * Times the wait has doubled since the last ack
   */
  private backoff: number

  /**
   * When the wait last doubled
   */
  private backedOffAt: number

  /**
   * Earliest moment anything in flight could be due
   */
  private nextResendAt: number

  /**
   * Packet being built
   */
  private readonly scratch: Uint8Array

  /**
   * Bytes used in scratch
   */
  private cursor: number

  /**
   * Reliable messages in the open packet
   */
  private carried: Outgoing[]

  /**
   * Messages from the packet being read
   */
  private reading: ReliableMessage[]

  /**
   * Lane of the message being read
   */
  private readingLane: number

  /**
   * Hands lane output to the reading list
   */
  private readonly deliver: Deliver

  /**
   * Usually built by ReliableHandler
   * @param options settings from the handler
   * @param wake called whenever there's something new to send
   */
  public constructor(options: PeerOptions, wake: (peer: ReliablePeer) => void) {
    this.address = options.address
    this.salt = options.salt
    this.session = options.session
    this.state = 'connecting'
    this.stats = {
      packetsSent: 0,
      packetsReceived: 0,
      resends: 0,
      bytesSent: 0,
      bytesReceived: 0,
    }
    this.lastReceivedAt = performance.now()
    this.lastSentAt = Number.NEGATIVE_INFINITY
    this.failed = false
    this.closing = false
    this.data = null
    this.cipher = null
    this.options = options
    this.wake = wake
    this.payloadSize = options.mtu - dataHeaderSize - messageHeaderSize
    this.maxFragments = Math.ceil(options.maxMessageSize / this.payloadSize)
    this.lanes = ReliablePeer.lanesOf(options, this.maxFragments)
    this.nextSequence = 0
    this.sentSequences = new Int32Array(ringSize).fill(-1)
    this.sentTimes = new Float64Array(ringSize)
    this.sentMessages = new Array<Outgoing[] | null>(ringSize).fill(null)
    this.receivedSequences = new Int32Array(ringSize).fill(-1)
    this.remoteSequence = 0
    this.receivedBits = 0
    this.hasRemote = false
    this.ackPending = false
    this.unacked = 0
    this.congestionWindow = options.congestion
      ? Math.min(options.window, 64)
      : options.window
    this.lastCutAt = Number.NEGATIVE_INFINITY
    this.flightBytes = 0
    this.flightLimit = options.pacing
      ? initialFlight * options.mtu
      : Number.POSITIVE_INFINITY
    this.flightThreshold = Number.POSITIVE_INFINITY
    this.shrunkAt = Number.NEGATIVE_INFINITY
    this.tokens = options.maxSendRate
    this.refilledAt = performance.now()
    this.smoothed = 0
    this.variation = 0
    this.sampled = false
    this.timeout = 100
    this.backoff = 0
    this.backedOffAt = Number.NEGATIVE_INFINITY
    this.nextResendAt = Number.POSITIVE_INFINITY
    this.scratch = new Uint8Array(options.mtu)
    this.cursor = 0
    this.carried = []
    this.reading = []
    this.readingLane = 0
    this.deliver = (content: Uint8Array): void => {
      this.reading.push(
        new ReliableMessage(this, this.readingLane, ByteBuf.wrap(content)),
      )
    }
  }

  /**
   * Builds a lane per setting
   * @param options settings from the handler
   * @param maxFragments most pieces per message
   */
  private static lanesOf(options: PeerOptions, maxFragments: number): Lane[] {
    const limits: LaneLimits = {
      window: options.window,
      maxMessageSize: options.maxMessageSize,
      maxHeldBytes: (options.window + maxFragments) * options.mtu,
    }

    return options.lanes.map(
      (lane: LaneOptions): Lane => new Lane(lane, limits),
    )
  }

  /**
   * Smoothed round trip in ms
   */
  public get rtt(): number {
    return this.smoothed
  }

  /**
   * Queues a message, it goes out on the next flush or tick
   * @param lane lane number
   * @param content the bytes, don't change them afterwards
   */
  public send(lane: number, content: ByteBuf | Uint8Array | string): void {
    const bytes = ReliablePeer.bytesOf(content)
    const target = this.lanes[lane]
    if (target === undefined) throw new RangeError('Lane is unknown')
    const reason = this.refusal(target, bytes)
    if (reason !== null) throw new RangeError(reason)

    target.enqueue(lane, target.reliable ? this.split(bytes) : [bytes])
    this.wake(this)
  }

  /**
   * Hangs up on the next pass
   */
  public close(): void {
    if (this.state === 'closed') return

    this.closing = true
    this.wake(this)
  }

  /**
   * Why a send can't go ahead, or null
   * @param lane the target lane
   * @param bytes the message
   */
  private refusal(lane: Lane, bytes: Uint8Array): string | null {
    if (this.state === 'closed' || this.closing) return 'Peer is closed'
    if (bytes.length > this.options.maxMessageSize) {
      return 'Message is too large'
    }

    if (!lane.reliable && bytes.length > this.payloadSize) {
      return 'Message is too large'
    }

    if (lane.queuedBytes + bytes.length > this.options.maxQueuedBytes) {
      return 'Send queue is full'
    }

    return null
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
    if (typeof content === 'string') return encoder.encode(content)

    return content
  }

  /**
   * Reads a data packet whose kind and session already checked out
   * @param bytes the whole packet
   * @param now current time in ms
   * @param out gets every message that's ready
   */
  public receive(
    bytes: Uint8Array,
    now: number,
    out: ReliableMessage[],
  ): ReceiptKind {
    const cipher = this.cipher
    const replays = cipher === null ? 0 : cipher.replays
    const body = cipher === null ? bytes : cipher.open(bytes)
    if (body === null) {
      return cipher?.replays === replays ? Receipt.malformed : Receipt.replayed
    }

    const sequence = ((bytes[5] ?? 0) << 8) | (bytes[6] ?? 0)
    if (this.stale(sequence)) return Receipt.stale

    this.lastReceivedAt = now
    if (((bytes[0] ?? 0) & ackFlag) !== 0) {
      const ack = ((bytes[7] ?? 0) << 8) | (bytes[8] ?? 0)
      const bits =
        ((bytes[9] ?? 0) << 24) |
        ((bytes[10] ?? 0) << 16) |
        ((bytes[11] ?? 0) << 8) |
        (bytes[12] ?? 0)
      this.acknowledgePackets(ack, bits, now)
    }

    const start = cipher === null ? dataHeaderSize : 0
    this.reading = out
    const receipt = this.read(body, start)
    if (receipt !== Receipt.taken) return receipt

    this.track(sequence)
    this.stats.packetsReceived += 1
    this.stats.bytesReceived += bytes.length
    if (body.length > start) {
      this.ackPending = true
      this.unacked += 1
    }

    return receipt
  }

  /**
   * Current counters and send state
   */
  public snapshot(): PeerSnapshot {
    let queued = 0
    let inFlight = 0
    for (const lane of this.lanes) {
      queued += lane.queue.length
      inFlight += lane.flights
    }

    const snapshot: PeerSnapshot = {
      ...this.stats,
      queued,
      inFlight,
      rtt: this.smoothed,
      window: this.congestionWindow,
      flightLimit: this.flightLimit,
    }

    return snapshot
  }

  /**
   * Whether it owes two acks, has a resend due or has messages it could send now
   */
  public get hasWork(): boolean {
    if (this.unacked >= 2 || this.nextResendAt <= this.lastReceivedAt) {
      return true
    }

    const limit = this.congestionWindow
    const open = this.flightBytes < this.flightLimit
    for (const lane of this.lanes) {
      if (lane.queue.length === 0) continue
      if (!lane.reliable || (open && lane.hasRoom(limit))) return true
    }

    return false
  }

  /**
   * Whether a tick has anything to do for it, checked before packing
   * @param now current time in ms
   */
  public isDue(now: number): boolean {
    if (this.ackPending || now >= this.nextResendAt) return true
    if (now - this.lastSentAt >= this.options.keepalive) return true

    for (const lane of this.lanes) if (lane.queue.length > 0) return true
    return false
  }

  /**
   * Whether it's owed an ack
   */
  public get owesAck(): boolean {
    return this.ackPending
  }

  /**
   * Whether a packet is stale or a repeat
   * @param sequence its sequence
   */
  private stale(sequence: number): boolean {
    if (this.receivedSequences[sequence & ringMask] === sequence) return true

    return (
      this.hasRemote &&
      !isNewer(sequence, this.remoteSequence) &&
      ((this.remoteSequence - sequence) & 0xffff) >= ringSize
    )
  }

  /**
   * Remembers a sequence to ack
   * @param sequence packet number
   */
  private track(sequence: number): void {
    this.receivedSequences[sequence & ringMask] = sequence
    if (!this.hasRemote) {
      this.hasRemote = true
      this.remoteSequence = sequence
      this.receivedBits = 0
      return
    }

    if (isNewer(sequence, this.remoteSequence)) {
      const shift = (sequence - this.remoteSequence) & 0xffff
      this.receivedBits =
        shift > 32
          ? 0
          : shift === 32
            ? 0x80000000
            : ((this.receivedBits << shift) | (1 << (shift - 1))) >>> 0
      this.remoteSequence = sequence
      return
    }

    const distance = (this.remoteSequence - sequence) & 0xffff
    if (distance <= 32) {
      this.receivedBits = (this.receivedBits | (1 << (distance - 1))) >>> 0
    }
  }

  /**
   * Works through the ack and the 32 bits behind it
   * @param ack newest packet it has
   * @param bits which of the 32 before that it has
   * @param now current time in ms
   */
  private acknowledgePackets(ack: number, bits: number, now: number): void {
    this.acknowledgePacket(ack, now)

    let remaining = bits
    while (remaining !== 0) {
      const lowest = remaining & -remaining
      this.acknowledgePacket((ack - 32 + Math.clz32(lowest)) & 0xffff, now)
      remaining ^= lowest
    }

    let missing = ~bits & ~3
    while (missing !== 0) {
      const lowest = missing & -missing
      this.lose((ack - 32 + Math.clz32(lowest)) & 0xffff, now)
      missing ^= lowest
    }
  }

  /**
   * Fast resend after three newer acks
   * @param sequence the packet's sequence
   * @param now current time in ms
   */
  private lose(sequence: number, now: number): void {
    const slot = sequence & ringMask
    if (this.sentSequences[slot] !== sequence) return
    this.sentSequences[slot] = -1

    const messages = this.sentMessages[slot]
    this.sentMessages[slot] = null
    if (messages === null || messages === undefined) return

    for (const message of messages) {
      if (!message.acked) message.lastSent = Number.NEGATIVE_INFINITY
    }

    this.nextResendAt = 0
    this.cut(now)
    this.shrink(this.sentTimes[slot] ?? now, now)
  }

  /**
   * Resets the flight limit after a quiet spell
   */
  private rest(): void {
    if (!this.options.pacing) return

    this.flightLimit = Math.min(
      this.flightLimit,
      initialFlight * this.options.mtu,
    )
  }

  /**
   * Halves the flight limit on loss
   * @param sentAt send time of the lost packet
   * @param now current time in ms
   */
  private shrink(sentAt: number, now: number): void {
    if (sentAt <= this.shrunkAt) return

    const floor = minFlight * this.options.mtu
    this.flightThreshold = Math.max(floor, this.flightLimit / 2)
    this.flightLimit = this.flightThreshold
    this.shrunkAt = now
  }

  /**
   * Settles acked messages
   * @param size acked bytes
   */
  private land(size: number): void {
    const limit = this.flightLimit
    if (this.flightBytes * 2 >= limit) {
      this.flightLimit =
        limit < this.flightThreshold
          ? limit + size
          : limit + (this.options.mtu * size) / limit
    }

    this.flightBytes -= size
  }

  /**
   * Marks a sent packet's contents delivered
   * @param sequence the packet's sequence
   * @param now current time in ms
   */
  private acknowledgePacket(sequence: number, now: number): void {
    const slot = sequence & ringMask
    if (this.sentSequences[slot] !== sequence) return
    this.sentSequences[slot] = -1

    this.sample(now - (this.sentTimes[slot] ?? now))
    const messages = this.sentMessages[slot]
    if (messages === null || messages === undefined) return
    this.sentMessages[slot] = null
    this.backoff = 0

    let landed = 0
    for (const message of messages) {
      if (this.lanes[message.lane]?.acknowledge(message) === true) {
        landed += message.payload.length + messageHeaderSize
      }
    }

    this.land(landed)

    if (this.options.congestion) {
      this.congestionWindow = Math.min(
        this.options.window,
        this.congestionWindow + messages.length,
      )
    }
  }

  /**
   * Halves the congestion window
   * @param now current time in ms
   */
  private cut(now: number): void {
    if (!this.options.congestion) return
    if (now - this.lastCutAt < Math.max(this.smoothed, 1)) return

    this.lastCutAt = now
    this.congestionWindow = Math.max(16, Math.floor(this.congestionWindow / 2))
  }

  /**
   * Folds a round trip sample into the estimate, RFC 6298 style
   * @param rtt the sample in ms
   */
  private sample(rtt: number): void {
    if (this.sampled) {
      this.variation =
        0.75 * this.variation + 0.25 * Math.abs(this.smoothed - rtt)
      this.smoothed = 0.875 * this.smoothed + 0.125 * rtt
    } else {
      this.sampled = true
      this.smoothed = rtt
      this.variation = rtt / 2
    }

    this.timeout = Math.min(
      maxTimeout,
      Math.max(30, this.smoothed + 4 * this.variation),
    )
  }

  /**
   * Hands messages to their lanes, false if any was refused
   * @param bytes the packet or its opened body
   * @param start where the first message begins
   */
  private read(bytes: Uint8Array, start: number): ReceiptKind {
    const end = bytes.length
    let offset = start
    let receipt: ReceiptKind = Receipt.taken

    while (offset < end) {
      const head = bytes[offset] ?? 0
      const laneIndex = head & 0x7f
      const lane = this.lanes[laneIndex]
      if (lane === undefined || offset + 4 > end) return Receipt.malformed

      const id = ((bytes[offset + 1] ?? 0) << 8) | (bytes[offset + 2] ?? 0)
      offset += 3
      let index = 0
      let count = 1
      if ((head & fragmentFlag) !== 0) {
        index = bytes[offset] ?? 0
        count = bytes[offset + 1] ?? 0
        offset += 2
        if (!lane.reliable || count < 2 || index >= count)
          return Receipt.malformed
        if (count > this.maxFragments) return Receipt.malformed
      }

      let length = 0
      let shift = 0
      let byte = 0x80
      while ((byte & 0x80) !== 0) {
        if (offset >= end || shift > 14) return Receipt.malformed
        byte = bytes[offset] ?? 0
        offset += 1
        length |= (byte & 0x7f) << shift
        shift += 7
      }

      if (offset + length > end) return Receipt.malformed

      this.readingLane = laneIndex
      const taken = lane.receive(
        id,
        index,
        count,
        bytes.subarray(offset, offset + length),
        this.deliver,
      )
      if (!taken) receipt = Receipt.refused
      offset += length
    }

    return receipt
  }

  /**
   * Builds every packet that's due, resends first, then new messages, then acks and keep-alives
   * @param now current time in ms
   * @param out gets each finished packet
   * @param force send a lone ack even if only one packet is owed one
   */
  public pack(now: number, out: Uint8Array[], force: boolean): void {
    if (this.state !== 'connected') return

    this.refill(now)
    if (this.flightBytes === 0 && now - this.lastSentAt > this.timeout) {
      this.rest()
    }

    if (now >= this.nextResendAt) this.resend(now, out)
    for (const lane of this.lanes) this.fresh(lane, now, out)
    this.seal(now, out)

    const owed = this.ackPending && (force || this.unacked >= 2)
    if (owed || now - this.lastSentAt >= this.options.keepalive) {
      this.cursor = dataHeaderSize
      this.seal(now, out)
    }
  }

  /**
   * Tops up the send budget
   * @param now current time in ms
   */
  private refill(now: number): void {
    const rate = this.options.maxSendRate
    if (rate === 0) return

    const burst = Math.max(this.options.mtu * 4, rate / 20)
    this.tokens = Math.min(
      burst,
      this.tokens + (rate * (now - this.refilledAt)) / 1000,
    )
    this.refilledAt = now
  }

  /**
   * Sends again anything that's gone unacked too long
   * @param now current time in ms
   * @param out gets each finished packet
   */
  private resend(now: number, out: Uint8Array[]): void {
    const limited = this.options.maxSendRate !== 0
    const wait = this.wait()
    let next = Number.POSITIVE_INFINITY
    let sent = false
    let expired = false

    for (const lane of this.lanes) {
      const end = lane.flightEnd
      for (let id = lane.flightStart; id !== end; id = (id + 1) & 0xffff) {
        const message = lane.flying(id)
        if (message === undefined) continue

        const due = message.lastSent + wait
        if (due > now) {
          if (due < next) next = due
          continue
        }

        if (limited && this.tokens <= 0) {
          next = now
          continue
        }

        if (Number.isFinite(message.lastSent)) {
          expired = true
          this.shrink(message.lastSent, now)
        }

        this.append(message, true, now, out)
        this.stats.resends += 1
        sent = true
      }
    }

    if (expired) this.slow(now, wait)
    if (sent) next = Math.min(next, now + this.wait())
    this.nextResendAt = next
  }

  /**
   * Current resend wait
   */
  private wait(): number {
    return Math.min(maxTimeout, this.timeout * 2 ** this.backoff)
  }

  /**
   * Doubles the wait after a timeout
   * @param now current time in ms
   * @param wait the wait that ran out
   */
  private slow(now: number, wait: number): void {
    this.cut(now)
    if (now - this.backedOffAt < wait || this.backoff >= 6) return

    this.backoff += 1
    this.backedOffAt = now
  }

  /**
   * Moves queued messages into packets, as far as the window allows
   * @param lane the lane to drain
   * @param now current time in ms
   * @param out gets each finished packet
   */
  private fresh(lane: Lane, now: number, out: Uint8Array[]): void {
    const queue = lane.queue
    if (queue.length === 0) return

    const limited = this.options.maxSendRate !== 0
    const limit = this.congestionWindow
    let taken = 0
    for (const message of queue) {
      if (limited && this.tokens <= 0) break
      if (lane.reliable) {
        if (this.flightBytes >= this.flightLimit) break
        if (!lane.hasRoom(limit)) break
        lane.launch(message)
        this.flightBytes += message.payload.length + messageHeaderSize
      } else {
        lane.queuedBytes -= message.payload.length
      }

      this.append(message, lane.reliable, now, out)
      taken += 1
    }

    if (lane.reliable && taken > 0) {
      this.nextResendAt = Math.min(this.nextResendAt, now + this.timeout)
    }

    if (taken === queue.length) queue.length = 0
    else queue.splice(0, taken)
  }

  /**
   * Writes one message into the open packet, sealing it first if it won't fit
   * @param message what to write
   * @param reliable whether to track it for acks
   * @param now current time in ms
   * @param out gets the packet if it gets sealed
   */
  private append(
    message: Outgoing,
    reliable: boolean,
    now: number,
    out: Uint8Array[],
  ): void {
    const length = message.payload.length
    const fragmented = message.count > 1
    const size =
      (fragmented ? 6 : 4) + (length < 0x80 ? 0 : length < 0x4000 ? 1 : 2)
    if (this.cursor + size + length > this.options.mtu) this.seal(now, out)
    if (this.cursor === 0) this.cursor = dataHeaderSize

    const scratch = this.scratch
    let offset = this.cursor
    scratch[offset++] = fragmented ? message.lane | fragmentFlag : message.lane
    scratch[offset++] = message.id >>> 8
    scratch[offset++] = message.id & 0xff
    if (fragmented) {
      scratch[offset++] = message.index
      scratch[offset++] = message.count
    }

    let value = length
    while (value >= 0x80) {
      scratch[offset++] = (value & 0x7f) | 0x80
      value >>>= 7
    }

    scratch[offset++] = value
    scratch.set(message.payload, offset)
    this.cursor = offset + length
    this.tokens -= size + length
    if (!reliable) return

    message.lastSent = now
    message.sends += 1
    if (message.sends > this.options.maxResends) this.failed = true
    this.carried.push(message)
  }

  /**
   * Finishes the open packet, if there is one
   * @param now current time in ms
   * @param out gets the packet
   */
  private seal(now: number, out: Uint8Array[]): void {
    if (this.cursor === 0) return

    const scratch = this.scratch
    const sequence = this.nextSequence
    const session = this.session
    scratch[0] = PacketKind.data | (this.hasRemote ? ackFlag : 0)
    scratch[1] = session >>> 24
    scratch[2] = (session >>> 16) & 0xff
    scratch[3] = (session >>> 8) & 0xff
    scratch[4] = session & 0xff
    scratch[5] = sequence >>> 8
    scratch[6] = sequence & 0xff
    scratch[7] = this.remoteSequence >>> 8
    scratch[8] = this.remoteSequence & 0xff
    scratch[9] = this.receivedBits >>> 24
    scratch[10] = (this.receivedBits >>> 16) & 0xff
    scratch[11] = (this.receivedBits >>> 8) & 0xff
    scratch[12] = this.receivedBits & 0xff
    const cipher = this.cipher
    const packet =
      cipher === null
        ? scratch.slice(0, this.cursor)
        : cipher.seal(scratch.subarray(0, this.cursor))
    out.push(packet)
    this.stats.bytesSent += packet.length

    const slot = sequence & ringMask
    this.sentSequences[slot] = sequence
    this.sentTimes[slot] = now
    if (this.carried.length === 0) {
      this.sentMessages[slot] = null
    } else {
      this.sentMessages[slot] = this.carried
      this.carried = []
    }

    this.nextSequence = (sequence + 1) & 0xffff
    this.cursor = 0
    this.ackPending = false
    this.unacked = 0
    this.lastSentAt = now
    this.stats.packetsSent += 1
  }
}
