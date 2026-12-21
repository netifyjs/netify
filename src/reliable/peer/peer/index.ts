import type { ByteBuf } from '../../../buffer/index.ts'
import type { PacketAddress } from '../../../udp/packet/index.ts'
import type { PacketCipher } from '../../cipher/index.ts'
import { type DisconnectReason, ReliableMessage } from '../../message/index.ts'
import { ackFlag, dataHeaderSize } from '../../packet/index.ts'
import { PeerGuard } from '../guard/index.ts'
import type { ReceiptKind } from '../kind/index.ts'
import { LaneSet } from '../lanes/index.ts'
import { PeerPacing } from '../pacing/index.ts'
import { Receipt } from '../receipt/index.ts'
import { PeerRtt } from '../rtt/index.ts'
import { PacketScanner } from '../scanner/index.ts'
import type { PeerStats } from '../stats/index.ts'
import { PacketTracker } from '../tracker/index.ts'
import { CongestionWindow } from '../window/index.ts'
import { PacketWire } from '../wire/index.ts'
import type { LaneOptions } from '../../lane/index.ts'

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
   * Seals and opens its packets, or null
   */
  readonly cipher: PacketCipher | null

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
   * Forged packets before this peer is dropped, 0 for no limit
   */
  readonly maxAuthFailures?: number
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
 * Where a peer is in its life
 */
export type PeerState = 'connecting' | 'connected' | 'closed'

/**
 * One connection over reliable UDP, owned by a ReliableHandler
 * @class
 */
export class ReliablePeer {
  /**
   * Longest finish waits for acks in ms
   */
  public static readonly defaultFinishTimeout: number = 5000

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
  public readonly session: number

  /**
   * Where it is in its life
   */
  public state: PeerState

  /**
   * Running counters
   */
  public readonly stats: PeerStats

  /**
   * Creation timestamp in ms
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
  public readonly cipher: PacketCipher | null

  /**
   * Latest moment to hang up in ms, or null
   */
  private deadline: number | null

  /**
   * Where the packet being read puts its messages
   */
  private arrivals: ReliableMessage[]

  /**
   * Keepalive interval in ms
   */
  private readonly keepalive: number

  /**
   * Tells the handler there's something to send
   */
  private readonly wake: (peer: ReliablePeer) => void

  /**
   * Lane collection and outbound fragmentation helper
   */
  private readonly lanes: LaneSet

  /**
   * Decryption budget and inbound rate guard
   */
  private readonly guard: PeerGuard

  /**
   * Round trip and retransmission timeout estimator
   */
  private readonly rttEstimator: PeerRtt

  /**
   * Congestion window and byte send rate limiter
   */
  private readonly window: CongestionWindow

  /**
   * Flight limit pacing controller
   */
  private readonly pacing: PeerPacing

  /**
   * Sequence, ack and packet loss tracker
   */
  private readonly tracker: PacketTracker

  /**
   * Inbound packet header scanner and lane dispatcher
   */
  private readonly scanner: PacketScanner

  /**
   * Outgoing datagram packer and sealer
   */
  private readonly wire: PacketWire

  /**
   * Usually built by ReliableHandler
   * @param options settings from the handler
   * @param wake called for newly queued sends
   */
  public constructor(options: PeerOptions, wake: (peer: ReliablePeer) => void) {
    const now = performance.now()
    const lanes = new LaneSet(options)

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
    this.createdAt = now
    this.lastReceivedAt = now
    this.deadline = null
    this.arrivals = []
    this.dirty = false
    this.restingIn = -1
    this.data = null
    this.cipher = options.cipher
    this.keepalive = options.keepalive
    this.wake = wake
    this.lanes = lanes
    this.guard = new PeerGuard(options, now)
    this.rttEstimator = new PeerRtt()
    this.window = new CongestionWindow(options, this.rttEstimator, now)
    this.pacing = new PeerPacing(options, this.rttEstimator)
    this.tracker = new PacketTracker(lanes.maxInFlight)
    this.scanner = new PacketScanner(
      lanes.all,
      options.maxMessageSize,
      lanes.maxFragments,
      (lane: number, content: ByteBuf): void => {
        this.arrivals.push(new ReliableMessage(this, lane, content))
      },
    )
    this.wire = new PacketWire(
      options,
      lanes.all,
      lanes.sendOrder,
      this.tracker,
      this.pacing,
      this.window,
      this.rttEstimator,
      this.stats,
    )
  }

  /**
   * Last time anything went to it
   */
  public get lastSentAt(): number {
    return this.wire.lastSentAt
  }

  /**
   * Whether a message ran out of resends
   */
  public get failed(): boolean {
    return this.wire.failed
  }

  /**
   * Whether forged packets went past the cap
   */
  public get authFailed(): boolean {
    return this.guard.authFailed
  }

  /**
   * Smoothed round trip in ms
   */
  public get rtt(): number {
    return this.rttEstimator.smoothed
  }

  /**
   * Whether it owes two acks, has a resend due or has messages it could send now
   */
  public get hasWork(): boolean {
    if (
      this.tracker.unacked >= 2 ||
      this.tracker.urgent.length > 0 ||
      this.rttEstimator.nextResendAt <= this.lastReceivedAt
    ) {
      return true
    }

    return this.lanes.hasReady(
      this.window.limit,
      this.pacing.flightBytes < this.pacing.flightLimit,
    )
  }

  /**
   * Next timestamp a tick has work for this peer, 0 for right now
   */
  public get quietUntil(): number {
    if (
      this.tracker.ackPending ||
      this.wire.failed ||
      this.closing ||
      this.tracker.urgent.length > 0 ||
      this.lanes.hasWaiting()
    ) {
      return 0
    }

    return Math.min(
      this.rttEstimator.nextResendAt,
      this.wire.lastSentAt + this.keepalive,
    )
  }

  /**
   * Whether it's owed an ack
   */
  public get owesAck(): boolean {
    return this.tracker.ackPending
  }

  /**
   * Queues a message, it goes out on the next flush or tick
   * @param lane lane number
   * @param content the bytes, don't change them afterwards
   */
  public send(lane: number, content: ByteBuf | Uint8Array | string): void {
    this.lanes.enqueue(lane, content, this.state === 'closed' || this.closing)
    this.wake(this)
  }

  /**
   * Whether it's hanging up
   */
  public get closing(): boolean {
    return this.deadline !== null
  }

  /**
   * Sends what's queued once and hangs up on the next pass
   */
  public close(): void {
    if (this.state === 'closed') return

    this.deadline = Number.NEGATIVE_INFINITY
    this.pacing.lift()
    this.wake(this)
  }

  /**
   * Hangs up once every reliable message is acked
   * @param timeout longest it may take in ms, 5 seconds by default
   */
  public finish(timeout: number = ReliablePeer.defaultFinishTimeout): void {
    if (!Number.isFinite(timeout) || timeout < 0) {
      throw new RangeError('Timeout is invalid')
    }

    if (this.state === 'closed' || this.closing) return

    this.deadline = performance.now() + timeout
    this.wake(this)
  }

  /**
   * Why it should hang up now, or null
   * @param now current time in ms
   */
  public ending(now: number): DisconnectReason | null {
    if (this.wire.failed) return 'resends'
    if (this.deadline === null) return null
    if (this.deadline === Number.NEGATIVE_INFINITY) return 'local'
    if (this.lanes.isIdle()) return 'local'

    return now >= this.deadline ? 'timeout' : null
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
      const opened = this.guard.open(cipher, bytes)
      if (opened === null) return this.guard.failureReceipt

      body = opened
    }

    if (!this.guard.allowInbound(now)) return Receipt.refused

    const sequence = ((bytes[5] ?? 0) << 8) | (bytes[6] ?? 0)
    if (this.tracker.stale(sequence)) return Receipt.stale

    const start = cipher === null ? dataHeaderSize : 0
    const messageCount = this.scanner.scan(body, start)
    if (messageCount < 0) return Receipt.malformed

    this.lastReceivedAt = now
    if (((bytes[0] ?? 0) & ackFlag) !== 0) {
      const ack = ((bytes[7] ?? 0) << 8) | (bytes[8] ?? 0)
      const bits =
        ((bytes[9] ?? 0) << 24) |
        ((bytes[10] ?? 0) << 16) |
        ((bytes[11] ?? 0) << 8) |
        (bytes[12] ?? 0)
      this.tracker.acknowledgePackets(
        ack,
        bits,
        now,
        this.lanes.all,
        this.rttEstimator,
        this.pacing,
        this.window,
      )
    }

    this.arrivals = out
    const receipt = this.scanner.read(body, messageCount)
    if (receipt !== Receipt.taken) return receipt

    this.tracker.track(sequence)
    this.stats.packetsReceived += 1
    this.stats.bytesReceived += bytes.length
    if (body.length > start) this.tracker.notePayload()

    return receipt
  }

  /**
   * Checks a control packet really came from the other side
   * @param bytes the control packet
   */
  public authenticate(bytes: Uint8Array): ReceiptKind {
    const cipher = this.cipher
    if (cipher === null) return Receipt.taken

    return this.guard.open(cipher, bytes) === null
      ? this.guard.failureReceipt
      : Receipt.taken
  }

  /**
   * Current counters and send state
   */
  public snapshot(): PeerSnapshot {
    const snapshot: PeerSnapshot = {
      ...this.stats,
      queued: this.lanes.queued(),
      inFlight: this.lanes.inFlight(),
      rtt: this.rttEstimator.smoothed,
      window: Math.floor(this.window.limit),
      flightLimit: this.pacing.flightLimit,
    }

    return snapshot
  }

  /**
   * Whether a tick has anything to do for it, checked before packing
   * @param now current time in ms
   */
  public isDue(now: number): boolean {
    if (
      this.tracker.ackPending ||
      this.tracker.urgent.length > 0 ||
      now >= this.rttEstimator.nextResendAt
    ) {
      return true
    }

    if (now - this.wire.lastSentAt >= this.keepalive) return true

    return this.lanes.hasWaiting()
  }

  /**
   * Builds every packet that's due, resends first, then new messages, then acks and keep-alives
   * @param now current time in ms
   * @param out gets each finished packet
   * @param force send a lone ack even for one packet
   */
  public pack(now: number, out: Uint8Array[], force: boolean): void {
    if (this.state !== 'connected') return

    this.wire.pack(now, out, force)
  }
}
