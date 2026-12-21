import type { Lane, Outgoing } from '../../lane/index.ts'
import { isNewer, messageHeaderSize } from '../../packet/index.ts'
import { ReplayWindow } from '../../replay/index.ts'
import type { PeerPacing } from '../pacing/index.ts'
import { PeerRtt } from '../rtt/index.ts'
import type { CongestionWindow } from '../window/index.ts'

/**
 * Sent and received packet sequence tracking, acknowledgements and loss detection
 * @class
 */
export class PacketTracker {
  /**
   * Fewest packets either ring can remember, a power of two
   */
  private static readonly minRing: number = 1024

  /**
   * Most packets either ring can remember, a power of two
   */
  private static readonly maxRing: number = 16_384

  /**
   * Packets one ack covers, its own included
   */
  private static readonly ackReach: number = 33

  /**
   * Packets at the end of an ack that aren't judged lost yet
   */
  private static readonly ackSlack: number = 3

  /**
   * Sent packets a peer remembers to begin with, a power of two
   */
  private static readonly sentStart: number = 64

  /**
   * Late packets remembered for an ack of their own
   */
  private static readonly maxStrays: number = 64

  /**
   * Sequence for the next outgoing packet
   */
  public nextSequence: number

  /**
   * Newest sequence had from the remote peer
   */
  public remoteSequence: number

  /**
   * Which of the 32 before remoteSequence came in
   */
  public receivedBits: number

  /**
   * Late packets the usual ack can't cover
   */
  public readonly strays: number[]

  /**
   * Whether any data packet came in yet
   */
  public hasRemote: boolean

  /**
   * Whether the remote peer is owed an ack
   */
  public ackPending: boolean

  /**
   * Data packets since the last ack
   */
  public unacked: number

  /**
   * Lost reliable messages queued for immediate resend
   */
  public readonly urgent: Outgoing[]

  /**
   * Masks a sequence down to its sent slot
   */
  private sentMask: number

  /**
   * Sequence held in each sent slot, or -1
   */
  private sentSequences: Int32Array

  /**
   * Timestamps for each sent slot
   */
  private sentTimes: Float64Array

  /**
   * Reliable messages each sent slot carried
   */
  private sentMessages: (Outgoing[] | null)[]

  /**
   * Round each sent slot went out in
   */
  private sentRounds: Uint32Array

  /**
   * Bytes each sent slot was written off for, 0 if it wasn't
   */
  private lostBytes: Uint16Array

  /**
   * Biggest the sent rings can grow, a power of two
   */
  private readonly maxSent: number

  /**
   * Packets had lately, numbered without the wrap
   */
  private readonly received: ReplayWindow

  /**
   * Newest packet number acked so far
   */
  private ackedTo: number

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
   * Cleared carried arrays waiting for reuse
   */
  private readonly carriedPool: Outgoing[][]

  /**
   * Fresh packet sequence and acknowledgement state
   * @param maxInFlight most reliable messages unacked at once
   */
  public constructor(maxInFlight: number) {
    const ring = PacketTracker.ringFor(maxInFlight)

    this.maxSent = ring
    this.nextSequence = 0
    this.sentMask = PacketTracker.sentStart - 1
    this.sentSequences = new Int32Array(PacketTracker.sentStart).fill(-1)
    this.sentTimes = new Float64Array(PacketTracker.sentStart)
    this.sentMessages = new Array<Outgoing[] | null>(
      PacketTracker.sentStart,
    ).fill(null)
    this.sentRounds = new Uint32Array(PacketTracker.sentStart)
    this.lostBytes = new Uint16Array(PacketTracker.sentStart)
    this.received = new ReplayWindow(ring)
    this.ackedTo = -1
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
    this.carriedPool = []
  }

  /**
   * Whether a packet is stale or a repeat
   * @param sequence its sequence
   */
  public stale(sequence: number): boolean {
    return this.hasRemote && this.received.refuses(this.numberOf(sequence))
  }

  /**
   * Remembers a sequence to ack
   * @param sequence packet number
   */
  public track(sequence: number): void {
    const number = this.numberOf(sequence)
    this.received.add(number)
    if (!this.hasRemote) {
      this.hasRemote = true
      this.ackedTo = number - 1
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
    } else if (
      number <= this.ackedTo &&
      this.strays.length < PacketTracker.maxStrays
    ) {
      this.strays.push(sequence)
    }
  }

  /**
   * Marks an inbound payload packet as owing an acknowledgement
   */
  public notePayload(): void {
    this.ackPending = true
    this.unacked += 1
  }

  /**
   * Which of the 32 packets before one arrived
   * @param sequence the packet's sequence
   */
  public around(sequence: number): number {
    const number = this.numberOf(sequence)
    let bits = 0
    for (let distance = 1; distance <= 32; distance++) {
      if (this.received.contains(number - distance)) bits |= 1 << (distance - 1)
    }

    return bits >>> 0
  }

  /**
   * Next packet to ack that an ack for the newest can't reach, or -1
   */
  public overdue(): number {
    const received = this.received
    const newest = received.newest
    if (newest - this.ackedTo <= PacketTracker.ackReach) return -1

    this.ackedTo = Math.max(this.ackedTo, newest - received.size)

    while (newest - this.ackedTo > PacketTracker.ackReach) {
      const from = this.ackedTo
      const to = from + PacketTracker.ackReach - PacketTracker.ackSlack
      this.ackedTo = to

      for (let number = to; number > from; number--) {
        if (!received.contains(number)) continue

        this.ackedTo = number
        return number & 0xffff
      }
    }

    return -1
  }

  /**
   * Notes that an ack for the newest packet went out
   */
  public settle(): void {
    this.ackedTo = this.received.newest
    this.ackPending = false
    this.unacked = 0
  }

  /**
   * Records a sealed outgoing packet and hands back the next carried buffer
   * @param sequence packet sequence
   * @param now current time in ms
   * @param round current pacing round
   * @param carried reliable messages carried by the packet
   */
  public recordSent(
    sequence: number,
    now: number,
    round: number,
    carried: Outgoing[],
  ): Outgoing[] {
    const slot = this.slotFor(sequence, now)
    this.sentSequences[slot] = sequence
    this.sentTimes[slot] = now
    this.sentRounds[slot] = round
    this.lostBytes[slot] = 0

    let nextCarried = carried
    if (carried.length === 0) {
      this.sentMessages[slot] = null
    } else {
      this.sentMessages[slot] = carried
      nextCarried = this.carriedPool.pop() ?? []
    }

    this.nextSequence = (sequence + 1) & 0xffff
    return nextCarried
  }

  /**
   * Works through the ack and the 32 bits behind it
   * @param ack newest packet it has
   * @param bits which of the 32 before that it has
   * @param now current time in ms
   * @param lanes peer lanes by index
   * @param rtt round trip estimator
   * @param pacing flight pacing state
   * @param window congestion window state
   */
  public acknowledgePackets(
    ack: number,
    bits: number,
    now: number,
    lanes: readonly Lane[],
    rtt: PeerRtt,
    pacing: PeerPacing,
    window: CongestionWindow,
  ): void {
    let remaining: number
    let missing: number

    if (!this.hasAck) {
      this.acknowledgePacket(ack, now, lanes, rtt, pacing, window)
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
      this.acknowledgePacket(ack, now, lanes, rtt, pacing, window)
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
      this.acknowledgePacket(ack, now, lanes, rtt, pacing, window)
      remaining = bits
      missing = (bits | 0) === -1 ? 0 : ~bits & ~3
    }

    while (remaining !== 0) {
      const lowest = remaining & -remaining
      this.acknowledgePacket(
        (ack - 32 + Math.clz32(lowest)) & 0xffff,
        now,
        lanes,
        rtt,
        pacing,
        window,
      )
      remaining ^= lowest
    }

    while (missing !== 0) {
      const lowest = missing & -missing
      this.lose((ack - 32 + Math.clz32(lowest)) & 0xffff, now, pacing, window)
      missing ^= lowest
    }
  }

  /**
   * Ring size with room for everything in flight
   * @param maxInFlight most reliable messages unacked at once
   */
  private static ringFor(maxInFlight: number): number {
    const size = Math.min(
      PacketTracker.maxRing,
      Math.max(PacketTracker.minRing, maxInFlight),
    )

    return 2 ** Math.ceil(Math.log2(size))
  }

  /**
   * Packet number behind a sequence that may have wrapped
   * @param sequence its sequence
   */
  private numberOf(sequence: number): number {
    if (!this.hasRemote) return sequence + 0x10000

    const newest = this.received.newest
    return newest + (((sequence - newest) << 16) >> 16)
  }

  /**
   * Slot a new packet is remembered in
   * @param sequence the packet's sequence
   * @param now current time in ms
   */
  private slotFor(sequence: number, now: number): number {
    const slot = sequence & this.sentMask
    if (this.sentMask + 1 >= this.maxSent || this.sentSequences[slot] === -1) {
      return slot
    }

    if (now - (this.sentTimes[slot] ?? 0) >= PeerRtt.maxTimeout) return slot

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
   * @param pacing flight pacing state
   * @param window congestion window state
   */
  private lose(
    sequence: number,
    now: number,
    pacing: PeerPacing,
    window: CongestionWindow,
  ): void {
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
    window.cut(now)
    pacing.blame(this.sentRounds[slot] ?? 0, lost)
  }

  /**
   * Marks a sent packet's contents delivered
   * @param sequence the packet's sequence
   * @param now current time in ms
   * @param lanes peer lanes by index
   * @param rtt round trip estimator
   * @param pacing flight pacing state
   * @param window congestion window state
   */
  private acknowledgePacket(
    sequence: number,
    now: number,
    lanes: readonly Lane[],
    rtt: PeerRtt,
    pacing: PeerPacing,
    window: CongestionWindow,
  ): void {
    const slot = sequence & this.sentMask
    if (this.sentSequences[slot] !== sequence) return
    this.sentSequences[slot] = -1

    const sampleRtt = now - (this.sentTimes[slot] ?? now)
    rtt.sample(sampleRtt)
    const messages = this.sentMessages[slot]
    if (messages === null || messages === undefined) return
    this.sentMessages[slot] = null
    rtt.clearBackoff()

    let landed = 0
    for (const message of messages) {
      const lane = lanes[message.lane]
      if (lane?.acknowledge(message) === true) {
        landed += message.payload.length + messageHeaderSize
        if (message.sends === 1 && Number.isFinite(message.lastSent)) {
          lane.recycle(message)
        }
      }
    }

    pacing.credit(
      this.sentRounds[slot] ?? 0,
      this.lostBytes[slot] ?? 0,
      landed,
      sampleRtt,
      now,
    )
    pacing.land(landed)
    window.grow(messages.length)

    messages.length = 0
    if (this.carriedPool.length < 64) this.carriedPool.push(messages)
  }
}
