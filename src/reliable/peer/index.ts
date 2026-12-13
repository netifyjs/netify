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
   * Biggest packet it sends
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
   * Most bytes per second sent to it, 0 for no limit
   */
  readonly maxSendRate: number

  /**
   * Paces new sends to the path
   */
  readonly pacing: boolean

  /**
   * Maximum inbound data packets per second from this peer, 0 for unlimited
   */
  readonly maxPacketsPerSecond?: number

  /**
   * Pre-decrypt bad packets per second tolerated from this peer, 64 by default
   */
  readonly maxBadPacketsPerSecond?: number

  /**
   * Authentication failures allowed before disconnecting this peer, 256 by default
   */
  readonly maxAuthFailures?: number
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
 * Most packets remembered for acks, a power of two
 */
const ringSize = 1024

/**
 * Sent packets a peer remembers to begin with, a power of two
 */
const sentStart = 64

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
const minFlight = 16

/**
 * A round losing more than one part in this many is congested
 */
const heavyLoss = 3

/**
 * Packets a round needs before it's judged
 */
const roundSample = 8

/**
 * Late packets remembered for an ack of their own
 */
const maxStrays = 64

/**
 * Round trip samples a round needs before its mean counts
 */
const rttSample = 16

/**
 * Startup growth over what the last round delivered
 */
const startGain = 1.5

/**
 * Growth in bytes per ms that shows more in flight paid off
 */
const goodWin = 1.1

/**
 * Most a startup round's trip may rise and still pay
 */
const startTrip = 1.2

/**
 * Most a probe's round trip may rise and still pay
 */
const probeTrip = 1.1

/**
 * Extra loss share a probe may show and still count as paying
 */
const lossSlack = 0.05

/**
 * How far the limit drops to try less
 */
const easeGain = 0.85

/**
 * Loss share a cruising path has to show before less in flight is tried
 */
const easeLoss = 0.005

/**
 * Share of the usual bytes per ms a round on less has to keep
 */
const easeKeep = 0.97

/**
 * Rounds between probes
 */
const probeGap = 8

/**
 * How far the limit reaches up to try more
 */
const probeGain = 1.25

/**
 * Rise over the calm round trip that counts as delay
 */
const delayRise = 1.5

/**
 * How long the calm round trip is remembered, in ms
 */
const calmSpan = 10_000

/**
 * Number of integers recorded per scanned message inside a data packet
 */
const scanStride = 6

/**
 * Reusable flat storage for parsed message descriptors during receive
 */
let scanRecords = new Int32Array(64 * scanStride)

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
   * Default pre-decrypt bad packets tolerated per second
   */
  public static readonly defaultMaxBadPacketsPerSecond: number = 64

  /**
   * Default failed decryptions allowed under one key
   */
  public static readonly defaultMaxAuthFailures: number = 256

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
   * When it was set up
   */
  public readonly createdAt: number

  /**
   * Last time it was heard from
   */
  public lastReceivedAt: number

  /**
   * Slot the handler will wake it in, or -1
   */
  public restingIn: number

  /**
   * Last time anything went to it
   */
  public lastSentAt: number

  /**
   * Whether a message ran out of resends
   */
  public failed: boolean

  /**
   * Whether authentication failures crossed the peer limit
   */
  public authFailed: boolean

  /**
   * Set by close, the handler hangs up on the next pass
   */
  public closing: boolean

  /**
   * Whether this peer is already queued in the handler's dirty set
   */
  public dirty: boolean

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
   * Lanes ordered by descending packing priority
   */
  private readonly sendOrder: readonly Lane[]

  /**
   * Inbound data packet rate cap per second, 0 for unlimited
   */
  private readonly maxPacketsPerSecond: number

  /**
   * Remaining inbound packet tokens
   */
  private inboundTokens: number

  /**
   * Last timestamp the inbound packet bucket refilled
   */
  private inboundRefilledAt: number

  /**
   * Pre-decrypt bad packet budget per second
   */
  private readonly maxBadPacketsPerSecond: number

  /**
   * Authentication failures allowed under one key
   */
  private readonly maxAuthFailures: number

  /**
   * Remaining pre-decrypt bad packet tokens
   */
  private badTokens: number

  /**
   * Last timestamp the bad packet bucket refilled
   */
  private badRefilledAt: number

  /**
   * Total authentication failures recorded on this peer
   */
  private authFailures: number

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
   * Masks a sequence down to its sent slot
   */
  private sentMask: number

  /**
   * Sequence held in each sent slot, or -1
   */
  private sentSequences: Int32Array

  /**
   * When each sent slot went out
   */
  private sentTimes: Float64Array

  /**
   * Reliable messages each sent slot carried
   */
  private sentMessages: (Outgoing[] | null)[]

  /**
   * Sequence held in each received slot, or -1
   */
  private readonly receivedSequences: Int32Array

  /**
   * Newest sequence had from it
   */
  private remoteSequence: number

  /**
   * Which of the 32 before remoteSequence came in
   */
  private receivedBits: number

  /**
   * Late packets the usual ack can't cover
   */
  private readonly strays: number[]

  /**
   * Whether any data packet came in yet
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
   * Whether an ack has been processed from the remote peer
   */
  private hasAck: boolean

  /**
   * Newest ack sequence seen from the remote peer
   */
  private lastAck: number

  /**
   * Combined ack bitmask seen at lastAck
   */
  private lastAckBits: number

  /**
   * Lost reliable messages queued for immediate resend
   */
  private readonly urgent: Outgoing[]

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
   * Whether the flight limit held a send back this round
   */
  private bound: boolean

  /**
   * Set once the path has shown how much it delivers
   */
  private cruising: boolean

  /**
   * Flight limit while cruising, before any probe or drain
   */
  private flightBase: number

  /**
   * Bytes per ms a cruising round usually gets through, or 0
   */
  private usualGood: number

  /**
   * Mean round trip a cruising round usually sees, in ms
   */
  private usualTrip: number

  /**
   * Round trip sums by the round each packet went out in
   */
  private readonly roundTrips: Float64Array

  /**
   * How many round trips each of those sums holds
   */
  private readonly roundCounts: Float64Array

  /**
   * How long each of the last four rounds lasted, in ms
   */
  private readonly roundSpans: Float64Array

  /**
   * Flight limit at the end of each of the last four rounds
   */
  private readonly roundLimits: Float64Array

  /**
   * Startup rounds in a row that couldn't grow the limit
   */
  private stalledRounds: number

  /**
   * Whether the probe in probedAt is trying less in flight
   */
  private probingDown: boolean

  /**
   * Whether the next probe should try less in flight
   */
  private easeNext: boolean

  /**
   * Share of its bytes a cruising round usually loses
   */
  private usualShare: number

  /**
   * Bytes per ms the last startup round that paid got through
   */
  private pastGood: number

  /**
   * Mean round trip of that round, in ms
   */
  private pastTrip: number

  /**
   * Flight limit that round ended on
   */
  private pastLimit: number

  /**
   * Round the limit last began reaching up in
   */
  private probedAt: number

  /**
   * Round the limit stays low until
   */
  private drainUntil: number

  /**
   * Round the limit next reaches up for more
   */
  private probeAt: number

  /**
   * Round each sent slot went out in
   */
  private sentRounds: Uint32Array

  /**
   * Bytes each sent slot was written off for, 0 if it wasn't
   */
  private lostBytes: Uint16Array

  /**
   * Ticks about once a round trip
   */
  private round: number

  /**
   * When the current round began
   */
  private roundStartedAt: number

  /**
   * Bytes acked from each of the last four rounds
   */
  private readonly roundAcked: Float64Array

  /**
   * Bytes lost from each of the last four rounds
   */
  private readonly roundLost: Float64Array

  /**
   * First round that can still cut the flight limit
   */
  private judgeFrom: number

  /**
   * Judged rounds in a row with loss and a raised round trip
   */
  private slowRounds: number

  /**
   * Bytes acked since the round began
   */
  private roundLanded: number

  /**
   * Cap on the flight limit during startup
   */
  private reach: number

  /**
   * Round trip samples added up since the round began
   */
  private roundRtt: number

  /**
   * How many samples that is
   */
  private roundSamples: number

  /**
   * Mean round trip of the last busy round, or 0
   */
  private busyRtt: number

  /**
   * Lowest such mean seen lately
   */
  private calmRtt: number

  /**
   * Lowest such mean from the spell before
   */
  private calmRttOld: number

  /**
   * When calmRtt last moved to calmRttOld
   */
  private calmTurnedAt: number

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
   * Cleared carried arrays waiting for reuse
   */
  private readonly carriedPool: Outgoing[][]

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
    this.createdAt = performance.now()
    this.lastReceivedAt = this.createdAt
    this.lastSentAt = Number.NEGATIVE_INFINITY
    this.failed = false
    this.authFailed = false
    this.closing = false
    this.dirty = false
    this.restingIn = -1
    this.data = null
    this.cipher = null
    this.options = options
    this.wake = wake
    this.payloadSize = options.mtu - dataHeaderSize - messageHeaderSize
    this.maxFragments = Math.ceil(options.maxMessageSize / this.payloadSize)
    this.lanes = ReliablePeer.lanesOf(options, this.maxFragments)
    this.sendOrder = ReliablePeer.orderLanes(this.lanes)
    this.maxPacketsPerSecond = options.maxPacketsPerSecond ?? 0
    this.inboundTokens = this.maxPacketsPerSecond
    this.inboundRefilledAt = this.createdAt
    this.maxBadPacketsPerSecond =
      options.maxBadPacketsPerSecond ??
      ReliablePeer.defaultMaxBadPacketsPerSecond
    this.maxAuthFailures =
      options.maxAuthFailures ?? ReliablePeer.defaultMaxAuthFailures
    this.badTokens = this.maxBadPacketsPerSecond
    this.badRefilledAt = Number.NEGATIVE_INFINITY
    this.authFailures = 0
    this.nextSequence = 0
    this.sentMask = sentStart - 1
    this.sentSequences = new Int32Array(sentStart).fill(-1)
    this.sentTimes = new Float64Array(sentStart)
    this.sentMessages = new Array<Outgoing[] | null>(sentStart).fill(null)
    this.receivedSequences = new Int32Array(ringSize).fill(-1)
    this.remoteSequence = 0
    this.receivedBits = 0
    this.strays = []
    this.hasRemote = false
    this.ackPending = false
    this.unacked = 0
    this.hasAck = false
    this.lastAck = 0
    this.lastAckBits = 0
    this.urgent = []
    this.congestionWindow = options.congestion
      ? Math.min(options.window, 64)
      : options.window
    this.lastCutAt = Number.NEGATIVE_INFINITY
    this.flightBytes = 0
    this.flightLimit = options.pacing
      ? initialFlight * options.mtu
      : Number.POSITIVE_INFINITY
    this.bound = false
    this.cruising = false
    this.flightBase = 0
    this.usualGood = 0
    this.usualTrip = 0
    this.roundTrips = new Float64Array(4)
    this.roundCounts = new Float64Array(4)
    this.roundSpans = new Float64Array(4)
    this.roundLimits = new Float64Array(4)
    this.probingDown = false
    this.easeNext = false
    this.usualShare = 0
    this.pastGood = 0
    this.pastTrip = 0
    this.pastLimit = 0
    this.stalledRounds = 0
    this.probedAt = -9
    this.drainUntil = 0
    this.probeAt = 0
    this.sentRounds = new Uint32Array(sentStart)
    this.lostBytes = new Uint16Array(sentStart)
    this.round = 0
    this.roundStartedAt = Number.NEGATIVE_INFINITY
    this.roundAcked = new Float64Array(4)
    this.roundLost = new Float64Array(4)
    this.judgeFrom = 2
    this.calmRtt = Number.POSITIVE_INFINITY
    this.calmRttOld = Number.POSITIVE_INFINITY
    this.calmTurnedAt = Number.NEGATIVE_INFINITY
    this.slowRounds = 0
    this.roundLanded = 0
    this.reach = Number.POSITIVE_INFINITY
    this.roundRtt = 0
    this.roundSamples = 0
    this.busyRtt = 0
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
    this.carriedPool = []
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

    if (bytes.length <= this.payloadSize || !target.reliable) {
      target.enqueueOne(lane, bytes)
    } else {
      target.enqueue(lane, this.split(bytes))
    }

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

    const pieces =
      bytes.length <= this.payloadSize
        ? 1
        : Math.ceil(bytes.length / this.payloadSize)
    const cost = bytes.length + pieces * Lane.messageOverhead
    const maxQueued = lane.maxQueuedBytes ?? this.options.maxQueuedBytes
    if (lane.queuedBytes + cost > maxQueued) {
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
    let body: Uint8Array
    if (cipher === null) {
      body = bytes
    } else {
      if (this.authFailed) return Receipt.refused
      if (this.maxBadPacketsPerSecond > 0 && !this.hasBadBudget(now)) {
        return Receipt.refused
      }

      const replays = cipher.replays
      const opened = cipher.open(bytes)
      if (opened === null) {
        if (cipher.replays !== replays) return Receipt.replayed

        this.recordAuthFailure()
        return Receipt.malformed
      }

      body = opened
    }

    if (this.maxPacketsPerSecond > 0 && !this.allowInbound(now)) {
      return Receipt.refused
    }

    const sequence = ((bytes[5] ?? 0) << 8) | (bytes[6] ?? 0)
    if (this.stale(sequence)) return Receipt.stale

    const start = cipher === null ? dataHeaderSize : 0
    const messageCount = this.scan(body, start)
    if (messageCount < 0) return Receipt.malformed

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

    this.reading = out
    const receipt = this.readScanned(body, messageCount)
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
   * Authenticates a sealed control packet against the peer's bad-packet budget
   * @param bytes the sealed control packet
   * @param now current time in ms
   */
  public authenticate(bytes: Uint8Array, now: number): ReceiptKind {
    const cipher = this.cipher
    if (cipher === null) return Receipt.taken
    if (this.authFailed) return Receipt.refused
    if (this.maxBadPacketsPerSecond > 0 && !this.hasBadBudget(now)) {
      return Receipt.refused
    }

    const replays = cipher.replays
    const opened = cipher.open(bytes)
    if (opened !== null) return Receipt.taken
    if (cipher.replays !== replays) return Receipt.replayed

    this.recordAuthFailure()
    return Receipt.malformed
  }

  /**
   * Whether the peer still has room in its per-second pre-decrypt bad-packet budget
   * @param now current time in ms
   */
  private hasBadBudget(now: number): boolean {
    const rate = this.maxBadPacketsPerSecond
    if (!Number.isFinite(this.badRefilledAt)) {
      this.badRefilledAt = now
    } else {
      const elapsed = now - this.badRefilledAt
      if (elapsed > 0) {
        this.badTokens = Math.min(
          rate,
          this.badTokens + (rate * elapsed) / 1000,
        )
        this.badRefilledAt = now
      }
    }

    return this.badTokens >= 1
  }

  /**
   * Charges one failed decryption against the bad-packet budget and integrity cap
   */
  private recordAuthFailure(): void {
    if (this.badTokens > 0) this.badTokens -= 1
    this.authFailures += 1
    if (this.maxAuthFailures > 0 && this.authFailures >= this.maxAuthFailures) {
      this.authFailed = true
    }
  }

  /**
   * Consumes one token from the inbound packet rate limiter
   * @param now current time in ms
   */
  private allowInbound(now: number): boolean {
    const rate = this.maxPacketsPerSecond
    const elapsed = now - this.inboundRefilledAt
    if (elapsed > 0) {
      this.inboundTokens = Math.min(
        rate,
        this.inboundTokens + (rate * elapsed) / 1000,
      )
      this.inboundRefilledAt = now
    }

    if (this.inboundTokens < 1) return false

    this.inboundTokens -= 1
    return true
  }

  /**
   * Current counters and send state
   */
  public snapshot(): PeerSnapshot {
    let queued = 0
    let inFlight = 0
    for (const lane of this.lanes) {
      queued += lane.waiting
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
    if (
      this.unacked >= 2 ||
      this.urgent.length > 0 ||
      this.nextResendAt <= this.lastReceivedAt
    ) {
      return true
    }

    const limit = this.congestionWindow
    const open = this.flightBytes < this.flightLimit
    for (const lane of this.lanes) {
      if (lane.waiting === 0) continue
      if (!lane.reliable || (open && lane.hasRoom(limit))) return true
    }

    return false
  }

  /**
   * When a tick next has something to do for it, 0 if that's now
   */
  public get quietUntil(): number {
    if (
      this.ackPending ||
      this.failed ||
      this.closing ||
      this.urgent.length > 0
    ) {
      return 0
    }

    for (const lane of this.lanes) if (lane.waiting > 0) return 0

    return Math.min(this.nextResendAt, this.lastSentAt + this.options.keepalive)
  }

  /**
   * Whether a tick has anything to do for it, checked before packing
   * @param now current time in ms
   */
  public isDue(now: number): boolean {
    if (this.ackPending || this.urgent.length > 0 || now >= this.nextResendAt) {
      return true
    }

    if (now - this.lastSentAt >= this.options.keepalive) return true

    for (const lane of this.lanes) if (lane.waiting > 0) return true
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
    } else if (this.strays.length < maxStrays) {
      this.strays.push(sequence)
    }
  }

  /**
   * Acks late packets the usual ack can't cover
   * @param now current time in ms
   * @param out gets each ack packet
   */
  private vouch(now: number, out: Uint8Array[]): void {
    const strays = this.strays
    const newest = this.remoteSequence
    strays.sort(
      (first: number, second: number): number =>
        ((newest - first) & 0xffff) - ((newest - second) & 0xffff),
    )

    let covered = -1
    for (const stray of strays) {
      if (covered !== -1 && ((covered - stray) & 0xffff) <= 32) continue

      this.cursor = dataHeaderSize
      this.seal(now, out, stray, this.around(stray))
      covered = stray
    }

    strays.length = 0
  }

  /**
   * Which of the 32 packets before one arrived
   * @param sequence the packet's sequence
   */
  private around(sequence: number): number {
    let bits = 0
    for (let distance = 1; distance <= 32; distance++) {
      const older = (sequence - distance) & 0xffff
      if (this.receivedSequences[older & ringMask] === older) {
        bits |= 1 << (distance - 1)
      }
    }

    return bits >>> 0
  }

  /**
   * Works through the ack and the 32 bits behind it
   * @param ack newest packet it has
   * @param bits which of the 32 before that it has
   * @param now current time in ms
   */
  private acknowledgePackets(ack: number, bits: number, now: number): void {
    let remaining: number
    let missing: number

    if (!this.hasAck) {
      this.acknowledgePacket(ack, now)
      remaining = bits
      missing = (bits | 0) === -1 ? 0 : ~bits & ~3
      this.hasAck = true
      this.lastAck = ack
      this.lastAckBits = bits >>> 0
    } else if (ack === this.lastAck) {
      const prior = this.lastAckBits
      remaining = bits & ~prior
      missing = 0
      this.lastAckBits = (prior | bits) >>> 0
    } else if (isNewer(ack, this.lastAck)) {
      this.acknowledgePacket(ack, now)
      const shift = (ack - this.lastAck) & 0xffff
      if (shift <= 32) {
        const priorAcked =
          shift === 32
            ? 0x80000000
            : (this.lastAckBits << shift) | (1 << (shift - 1))
        remaining = bits & ~priorAcked
        if ((bits | 0) === -1) {
          missing = 0
        } else {
          const priorLost = shift === 32 ? 0 : (~this.lastAckBits & ~3) << shift
          missing = ~bits & ~3 & ~(priorAcked | priorLost)
        }

        this.lastAck = ack
        this.lastAckBits = (bits | priorAcked) >>> 0
      } else {
        remaining = bits
        missing = (bits | 0) === -1 ? 0 : ~bits & ~3
        this.lastAck = ack
        this.lastAckBits = bits >>> 0
      }
    } else {
      this.acknowledgePacket(ack, now)
      remaining = bits
      missing = (bits | 0) === -1 ? 0 : ~bits & ~3
    }

    while (remaining !== 0) {
      const lowest = remaining & -remaining
      this.acknowledgePacket((ack - 32 + Math.clz32(lowest)) & 0xffff, now)
      remaining ^= lowest
    }

    while (missing !== 0) {
      const lowest = missing & -missing
      this.lose((ack - 32 + Math.clz32(lowest)) & 0xffff, now)
      missing ^= lowest
    }
  }

  /**
   * Slot a new packet is remembered in
   * @param sequence the packet's sequence
   * @param now current time in ms
   */
  private slotFor(sequence: number, now: number): number {
    const slot = sequence & this.sentMask
    if (this.sentMask >= ringMask || this.sentSequences[slot] === -1) {
      return slot
    }

    if (now - (this.sentTimes[slot] ?? 0) >= maxTimeout) return slot

    this.widenSent()
    return sequence & this.sentMask
  }

  /**
   * Doubles the rings that remember sent packets
   */
  private widenSent(): void {
    const size = (this.sentMask + 1) * 2
    const mask = size - 1
    const sequences = new Int32Array(size).fill(-1)
    const times = new Float64Array(size)
    const messages = new Array<Outgoing[] | null>(size).fill(null)
    const rounds = new Uint32Array(size)
    const lost = new Uint16Array(size)

    for (let slot = 0; slot <= this.sentMask; slot++) {
      const sequence = this.sentSequences[slot] ?? -1
      if (sequence < 0) continue

      const at = sequence & mask
      sequences[at] = sequence
      times[at] = this.sentTimes[slot] ?? 0
      messages[at] = this.sentMessages[slot] ?? null
      rounds[at] = this.sentRounds[slot] ?? 0
      lost[at] = this.lostBytes[slot] ?? 0
    }

    this.sentMask = mask
    this.sentSequences = sequences
    this.sentTimes = times
    this.sentMessages = messages
    this.sentRounds = rounds
    this.lostBytes = lost
  }

  /**
   * Marks unacked messages from a dropped packet for immediate resend
   * @param sequence the packet's sequence
   * @param now current time in ms
   */
  private lose(sequence: number, now: number): void {
    const slot = sequence & this.sentMask
    if (this.sentSequences[slot] !== sequence) return
    if (this.lostBytes[slot] !== 0) return

    const messages = this.sentMessages[slot]
    if (messages === null || messages === undefined) {
      this.sentSequences[slot] = -1
      return
    }

    let lost = 0
    for (const message of messages) {
      if (message.acked) continue
      if (Number.isFinite(message.lastSent)) {
        message.lastSent = Number.NEGATIVE_INFINITY
        this.urgent.push(message)
      }

      lost += message.payload.length + messageHeaderSize
    }

    if (lost === 0) {
      this.sentSequences[slot] = -1
      this.sentMessages[slot] = null
      return
    }

    this.lostBytes[slot] = lost
    this.cut(now)
    this.blame(this.sentRounds[slot] ?? 0, lost)
  }

  /**
   * Counts lost bytes against the round they went out in
   * @param round the round
   * @param bytes how many, negative to take them back
   */
  private blame(round: number, bytes: number): void {
    if (this.round - round > 2) return

    const slot = round & 3
    this.roundLost[slot] = (this.roundLost[slot] ?? 0) + bytes
  }

  /**
   * Counts an acked packet for its round
   * @param slot the packet's sent slot
   * @param landed bytes of it newly acked
   * @param rtt how long its ack took in ms
   * @param now current time in ms
   */
  private credit(slot: number, landed: number, rtt: number, now: number): void {
    const round = this.sentRounds[slot] ?? 0
    if (this.round - round > 2) return

    const written = this.lostBytes[slot] ?? 0
    const index = round & 3
    this.roundLost[index] = (this.roundLost[index] ?? 0) - written
    this.roundAcked[index] =
      (this.roundAcked[index] ?? 0) + Math.max(landed, written)
    this.roundTrips[index] = (this.roundTrips[index] ?? 0) + rtt
    this.roundCounts[index] = (this.roundCounts[index] ?? 0) + 1
    if (round !== this.round) return
    if (now - this.roundStartedAt >= this.smoothed + 2 * this.variation) {
      this.turn(now)
    }
  }

  /**
   * Starts a new round and judges the one from two back
   * @param now current time in ms
   */
  private turn(now: number): void {
    const ending = this.round & 3
    const judged = this.round - 2
    this.roundSpans[ending] = now - this.roundStartedAt
    this.roundLimits[ending] = this.flightLimit
    if (this.round > 0) {
      this.reach = Math.max(
        initialFlight * this.options.mtu,
        startGain * this.roundLanded,
      )
    }

    this.round += 1
    this.roundStartedAt = now
    this.roundLanded = 0
    this.roundAcked[this.round & 3] = 0
    this.roundLost[this.round & 3] = 0
    this.roundTrips[this.round & 3] = 0
    this.roundCounts[this.round & 3] = 0

    this.gauge(now)
    if (!this.options.pacing) return
    if (judged >= this.judgeFrom) this.judge(judged)
    if (!this.cruising && this.bound) this.sense()
    if (this.cruising) this.steer()
    this.bound = false
  }

  /**
   * Ends startup once delivery stops the limit growing
   */
  private sense(): void {
    this.stalledRounds =
      this.reach <= this.flightLimit ? this.stalledRounds + 1 : 0
    if (this.stalledRounds >= 2) this.settle(this.reach / startGain)
  }

  /**
   * Leaves startup and holds the flight limit
   * @param base bytes to hold in flight
   */
  private settle(base: number): void {
    this.cruising = true
    this.flightBase = Math.max(minFlight * this.options.mtu, base)
    this.usualGood = 0
    this.usualTrip = 0
    this.usualShare = 0
    this.drainUntil = this.round + 2
    this.probeAt = this.drainUntil + 4
    this.easeNext = true
    this.judgeFrom = this.round
  }

  /**
   * Sets the cruising flight limit for this round
   */
  private steer(): void {
    if (this.round >= this.probeAt) {
      this.probedAt = this.round
      this.probeAt = this.round + probeGap
      this.probingDown = this.easeNext
    }

    const floor = minFlight * this.options.mtu
    const base = this.flightBase
    if (this.round < this.drainUntil) {
      this.flightLimit = Math.max(floor, base / 2)
    } else if (this.round > this.probedAt + 1) {
      this.flightLimit = base
    } else if (this.probingDown) {
      this.flightLimit = Math.max(floor, base * easeGain)
    } else if (this.round > this.probedAt) {
      this.flightLimit = base * probeGain
    } else {
      this.flightLimit = base
    }
  }

  /**
   * Checks whether more in flight got more through
   * @param judged the round from two back
   * @param good bytes per ms of it that arrived
   * @param trip its mean round trip in ms
   * @param share how much of it was lost, 0 to 1
   */
  private weigh(
    judged: number,
    good: number,
    trip: number,
    share: number,
  ): void {
    if (!this.cruising) {
      this.climb(good, trip, this.roundLimits[judged & 3] ?? 0)
      return
    }

    const since = judged - this.probedAt
    if (judged < this.drainUntil + 2 || since === 0 || since === 2) return
    if (since !== 1) {
      const fresh = this.usualGood === 0
      this.usualGood = fresh ? good : 0.75 * this.usualGood + 0.25 * good
      this.usualTrip = fresh ? trip : 0.75 * this.usualTrip + 0.25 * trip
      this.usualShare = fresh ? share : 0.75 * this.usualShare + 0.25 * share
      return
    }

    if (this.usualGood === 0) return
    if (this.probingDown) {
      this.ease(good)
      return
    }

    const paid =
      good > this.usualGood * goodWin &&
      trip < this.usualTrip * probeTrip &&
      share < this.usualShare + lossSlack
    this.easeNext = !paid
    if (!paid) return

    this.flightBase *= probeGain
    this.probeAt = this.round
  }

  /**
   * Keeps the lower limit if less in flight got as much through
   * @param good bytes per ms of that round that arrived
   */
  private ease(good: number): void {
    const floor = minFlight * this.options.mtu
    const spare =
      this.usualShare > easeLoss &&
      good >= this.usualGood * easeKeep &&
      this.flightBase > floor
    this.easeNext = spare
    if (!spare) return

    this.flightBase = Math.max(floor, this.flightBase * easeGain)
    this.probeAt = this.round + 2
  }

  /**
   * Ends startup at the last limit that paid
   * @param good bytes per ms of the judged round that arrived
   * @param trip its mean round trip in ms
   * @param limit the flight limit it ended on
   */
  private climb(good: number, trip: number, limit: number): void {
    const first = this.pastGood === 0
    if (!first && limit < this.pastLimit * goodWin) return

    const paid =
      first ||
      (good > this.pastGood * goodWin && trip < this.pastTrip * startTrip)
    if (!paid) {
      this.settle(this.pastLimit)
      return
    }

    this.pastGood = good
    this.pastTrip = trip
    this.pastLimit = limit
  }

  /**
   * Folds the round's samples into busy and calm
   * @param now current time in ms
   */
  private gauge(now: number): boolean {
    const samples = this.roundSamples
    const mean = this.roundRtt / samples
    this.roundRtt = 0
    this.roundSamples = 0
    if (samples === 0) return false
    if (samples < rttSample) {
      if (this.busyRtt === 0) this.calmRtt = Math.min(this.calmRtt, mean)
      return false
    }

    if (this.busyRtt === 0) this.calmRtt = mean
    this.busyRtt = mean
    if (now - this.calmTurnedAt > calmSpan) {
      this.calmRttOld = this.calmRtt
      this.calmRtt = mean
      this.calmTurnedAt = now
    } else if (mean < this.calmRtt) {
      this.calmRtt = mean
    }

    return true
  }

  /**
   * Whether the round trip is well above calm
   */
  private get delayed(): boolean {
    return this.busyRtt > this.calm * delayRise
  }

  /**
   * Round trip of the path with nothing queued
   */
  private get calm(): number {
    return Math.min(this.calmRtt, this.calmRttOld)
  }

  /**
   * Judges a finished round
   * @param judged the round from two back
   */
  private judge(judged: number): void {
    const index = judged & 3
    const mtu = this.options.mtu
    const acked = this.roundAcked[index] ?? 0
    const lost = this.roundLost[index] ?? 0
    const span = this.roundSpans[index] ?? 0
    const count = this.roundCounts[index] ?? 0
    const total = acked + lost
    if (total < roundSample * mtu) return

    if (span > 0 && count > 0) {
      const trip = (this.roundTrips[index] ?? 0) / count
      this.weigh(judged, acked / span, trip, lost / total)
      if (judged < this.judgeFrom) return
    }

    const probed = judged - this.probedAt
    const lossy = lost > 0 && (probed < 0 || probed > 2)
    this.slowRounds = lossy && this.delayed ? this.slowRounds + 1 : 0
    if (!lossy) return
    if (lost * heavyLoss <= total && this.slowRounds < 2) return

    const base = this.cruising ? this.flightBase : this.flightLimit
    this.settle(base / 2)
    this.drainUntil = this.round
    this.flightLimit = this.flightBase
    this.slowRounds = 0
  }

  /**
   * Resets the flight limit after a quiet spell
   */
  private rest(): void {
    if (!this.options.pacing) return

    this.flightLimit = Math.min(
      this.flightLimit,
      Math.max(initialFlight * this.options.mtu, this.flightBase),
    )
  }

  /**
   * Settles acked messages
   * @param size acked bytes
   */
  private land(size: number): void {
    const limit = this.flightLimit
    if (this.cruising) {
      if (this.round === this.probedAt && !this.probingDown) {
        this.flightLimit = Math.min(
          this.flightBase * probeGain,
          limit + size * (probeGain - 1),
        )
      }
    } else if (this.flightBytes * 2 >= limit) {
      this.flightLimit = Math.max(limit, Math.min(limit + size, this.reach))
    }

    this.roundLanded += size
    this.flightBytes -= size
  }

  /**
   * Marks a sent packet's contents delivered
   * @param sequence the packet's sequence
   * @param now current time in ms
   */
  private acknowledgePacket(sequence: number, now: number): void {
    const slot = sequence & this.sentMask
    if (this.sentSequences[slot] !== sequence) return
    this.sentSequences[slot] = -1

    const rtt = now - (this.sentTimes[slot] ?? now)
    this.sample(rtt)
    const messages = this.sentMessages[slot]
    if (messages === null || messages === undefined) return
    const previousWait = this.backoff > 0 ? this.wait() : 0
    this.sentMessages[slot] = null
    this.backoff = 0
    if (previousWait > 0 && Number.isFinite(this.nextResendAt)) {
      this.nextResendAt -= previousWait - this.timeout
    }

    let landed = 0
    for (const message of messages) {
      const lane = this.lanes[message.lane]
      if (lane?.acknowledge(message) === true) {
        landed += message.payload.length + messageHeaderSize
        if (message.sends === 1 && Number.isFinite(message.lastSent)) {
          lane.recycle(message)
        }
      }
    }

    this.credit(slot, landed, rtt, now)
    this.land(landed)

    if (this.options.congestion) {
      this.congestionWindow = Math.min(
        this.options.window,
        this.congestionWindow + messages.length,
      )
    }

    messages.length = 0
    if (this.carriedPool.length < 64) this.carriedPool.push(messages)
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

    this.roundRtt += rtt
    this.roundSamples += 1

    const previous = this.timeout
    this.timeout = Math.min(
      maxTimeout,
      Math.max(30, this.smoothed + 4 * this.variation),
    )
    if (this.timeout < previous && Number.isFinite(this.nextResendAt)) {
      this.nextResendAt -= previous - this.timeout
    }
  }

  /**
   * Checks every message header and records offsets before mutating state, returning count or -1
   * @param bytes the packet or its opened body
   * @param start where the first message begins
   */
  private scan(bytes: Uint8Array, start: number): number {
    const end = bytes.length
    let offset = start
    let messages = 0

    while (offset < end) {
      const head = bytes[offset] ?? 0
      const laneIndex = head & 0x7f
      const lane = this.lanes[laneIndex]
      if (lane === undefined || offset + 4 > end) return -1

      const id = ((bytes[offset + 1] ?? 0) << 8) | (bytes[offset + 2] ?? 0)
      offset += 3
      let index = 0
      let count = 1
      if ((head & fragmentFlag) !== 0) {
        if (offset + 2 > end) return -1

        index = bytes[offset] ?? 0
        count = bytes[offset + 1] ?? 0
        offset += 2
        if (!lane.reliable || count < 2 || index >= count) return -1
        if (count > this.maxFragments) return -1
      }

      let length = 0
      let shift = 0
      let byte = 0x80
      while ((byte & 0x80) !== 0) {
        if (offset >= end || shift > 14) return -1
        byte = bytes[offset] ?? 0
        offset += 1
        length |= (byte & 0x7f) << shift
        shift += 7
      }

      if (offset + length > end || length > this.options.maxMessageSize) {
        return -1
      }

      const slot = messages * scanStride
      if (slot + scanStride > scanRecords.length) {
        const grown = new Int32Array(scanRecords.length * 2)
        grown.set(scanRecords)
        scanRecords = grown
      }

      scanRecords[slot] = laneIndex
      scanRecords[slot + 1] = id
      scanRecords[slot + 2] = index
      scanRecords[slot + 3] = count
      scanRecords[slot + 4] = offset
      scanRecords[slot + 5] = length
      messages += 1
      offset += length
    }

    return messages
  }

  /**
   * Hands scanned messages to their lanes without re-parsing headers
   * @param bytes the packet or its opened body
   * @param messageCount validated messages recorded in scanRecords
   */
  private readScanned(bytes: Uint8Array, messageCount: number): ReceiptKind {
    let receipt: ReceiptKind = Receipt.taken
    const records = scanRecords

    for (let item = 0; item < messageCount; item++) {
      const slot = item * scanStride
      const laneIndex = records[slot] ?? 0
      const lane = this.lanes[laneIndex]
      if (lane === undefined) return Receipt.malformed

      const offset = records[slot + 4] ?? 0
      const length = records[slot + 5] ?? 0
      this.readingLane = laneIndex
      const taken = lane.receive(
        records[slot + 1] ?? 0,
        records[slot + 2] ?? 0,
        records[slot + 3] ?? 1,
        bytes.subarray(offset, offset + length),
        this.deliver,
      )
      if (!taken) receipt = Receipt.refused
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

    if (this.urgent.length > 0) this.resendUrgent(now, out)
    if (now >= this.nextResendAt) this.resend(now, out)
    for (const lane of this.sendOrder) this.fresh(lane, now, out)
    this.seal(now, out)

    const owed = this.ackPending && (force || this.unacked >= 2)
    if (owed || now - this.lastSentAt >= this.options.keepalive) {
      this.cursor = dataHeaderSize
      this.seal(now, out)
    }

    if (this.strays.length > 0) this.vouch(now, out)
  }

  /**
   * Resends reliable messages queued by packet loss
   * @param now current time in ms
   * @param out gets each finished packet
   */
  private resendUrgent(now: number, out: Uint8Array[]): void {
    const urgent = this.urgent
    const limited = this.options.maxSendRate !== 0
    let sent = false

    for (let index = 0; index < urgent.length; index++) {
      const message = urgent[index]
      if (
        message === undefined ||
        message.acked ||
        Number.isFinite(message.lastSent)
      ) {
        continue
      }

      if (limited && this.tokens <= 0) {
        let write = 0
        for (let remain = index; remain < urgent.length; remain++) {
          const pending = urgent[remain]
          if (
            pending !== undefined &&
            !pending.acked &&
            !Number.isFinite(pending.lastSent)
          ) {
            urgent[write] = pending
            write += 1
          }
        }

        urgent.length = write
        if (sent) {
          this.nextResendAt = Math.min(this.nextResendAt, now + this.wait())
        }

        return
      }

      this.append(message, true, now, out)
      this.stats.resends += 1
      sent = true
    }

    urgent.length = 0
    if (sent) {
      this.nextResendAt = Math.min(this.nextResendAt, now + this.wait())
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

    for (const lane of this.sendOrder) {
      if (lane.flights === 0) continue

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
          this.blame(this.round - 2, message.payload.length + messageHeaderSize)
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
    const limited = this.options.maxSendRate !== 0
    const limit = this.congestionWindow
    let taken = 0
    for (
      let message = lane.peek();
      message !== undefined;
      message = lane.peek()
    ) {
      if (limited && this.tokens <= 0) break
      if (lane.reliable) {
        if (this.flightBytes >= this.flightLimit) {
          this.bound = true
          break
        }

        if (!lane.hasRoom(limit)) break
        lane.launch(message)
        this.flightBytes += message.payload.length + messageHeaderSize
      } else {
        lane.retire(message)
      }

      lane.dequeue()
      this.append(message, lane.reliable, now, out)
      if (!lane.reliable) lane.recycle(message)
      taken += 1
    }

    if (lane.reliable && taken > 0) {
      this.nextResendAt = Math.min(this.nextResendAt, now + this.timeout)
    }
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
    const maxResends =
      this.lanes[message.lane]?.maxResends ?? this.options.maxResends
    if (message.sends > maxResends) this.failed = true
    this.carried.push(message)
  }

  /**
   * Finishes the open packet, if there is one
   * @param now current time in ms
   * @param out gets the packet
   */
  private seal(
    now: number,
    out: Uint8Array[],
    ack: number = this.remoteSequence,
    bits: number = this.receivedBits,
  ): void {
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
    scratch[7] = ack >>> 8
    scratch[8] = ack & 0xff
    scratch[9] = bits >>> 24
    scratch[10] = (bits >>> 16) & 0xff
    scratch[11] = (bits >>> 8) & 0xff
    scratch[12] = bits & 0xff
    const cipher = this.cipher
    const packet =
      cipher === null
        ? scratch.slice(0, this.cursor)
        : cipher.seal(scratch, this.cursor)
    out.push(packet)
    this.stats.bytesSent += packet.length

    const slot = this.slotFor(sequence, now)
    this.sentSequences[slot] = sequence
    this.sentTimes[slot] = now
    this.sentRounds[slot] = this.round
    this.lostBytes[slot] = 0
    if (this.carried.length === 0) {
      this.sentMessages[slot] = null
    } else {
      this.sentMessages[slot] = this.carried
      this.carried = this.carriedPool.pop() ?? []
    }

    this.nextSequence = (sequence + 1) & 0xffff
    this.cursor = 0
    this.ackPending = false
    this.unacked = 0
    this.lastSentAt = now
    this.stats.packetsSent += 1
  }
}
