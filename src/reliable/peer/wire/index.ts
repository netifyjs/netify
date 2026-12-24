import { ByteBuf } from '../../../buffer/bytes/index.ts'
import type { PacketCipher } from '../../cipher/index.ts'
import type { Lane, Outgoing } from '../../lane/index.ts'
import {
  PacketKind,
  ackFlag,
  dataHeaderSize,
  fragmentFlag,
  messageHeaderSize,
} from '../../packet/index.ts'
import type { PeerOptions } from '../engine/index.ts'
import type { PeerPacing } from '../pacing/index.ts'
import type { PeerRtt } from '../rtt/index.ts'
import type { PeerStats } from '../stats/index.ts'
import type { PacketTracker } from '../tracker/index.ts'
import type { CongestionWindow } from '../window/index.ts'

/**
 * Outgoing datagram packer, resend scheduler and packet sealer for one peer
 * @class
 */
export class PacketWire {
  /**
   * Size of each shared bump slab for unencrypted outgoing packets
   */
  private static readonly slabSize: number = 32 * 1024

  /**
   * Largest unencrypted packet taken from the shared bump slab
   */
  private static readonly slabLimit: number = 4096

  /**
   * Current shared bump slab for unencrypted outgoing packets
   */
  private static slab: Uint8Array = PacketWire.allocate(PacketWire.slabSize)

  /**
   * Next free byte offset in the current bump slab
   */
  private static slabOffset = 0

  /**
   * Packet being built, shared by every peer
   */
  private static scratch: Uint8Array = new Uint8Array(0)

  /**
   * Last time anything went to this peer
   */
  public lastSentAt: number

  /**
   * Whether a message ran out of resends
   */
  public failed: boolean

  /**
   * Session id every packet carries
   */
  private readonly session: number

  /**
   * Seals finished packets, or null
   */
  private readonly cipher: PacketCipher | null

  /**
   * Peer lanes by index
   */
  private readonly lanes: readonly Lane[]

  /**
   * Lanes ordered by descending packing priority
   */
  private readonly sendOrder: readonly Lane[]

  /**
   * Packet sequence and ack tracker
   */
  private readonly tracker: PacketTracker

  /**
   * Flight pacing state
   */
  private readonly pacing: PeerPacing

  /**
   * Congestion window and byte send rate limiter
   */
  private readonly window: CongestionWindow

  /**
   * Round trip and timeout estimator
   */
  private readonly rtt: PeerRtt

  /**
   * Peer running counters
   */
  private readonly stats: PeerStats

  /**
   * Biggest packet built before sealing
   */
  private readonly mtu: number

  /**
   * Sends of one message before giving up
   */
  private readonly maxResends: number

  /**
   * Keepalive interval in ms
   */
  private readonly keepalive: number

  /**
   * Bytes used in scratch
   */
  private cursor: number

  /**
   * Reliable messages in the open packet
   */
  private carried: Outgoing[]

  /**
   * Fresh datagram packer for one peer
   * @param options peer session, cipher, mtu, resend and keepalive settings
   * @param lanes peer lanes by index
   * @param sendOrder lanes sorted by packing priority
   * @param tracker sequence and ack tracker
   * @param pacing flight pacing state
   * @param window congestion window and send rate limiter
   * @param rtt round trip and timeout estimator
   * @param stats peer running counters
   */
  public constructor(
    options: PeerOptions,
    lanes: readonly Lane[],
    sendOrder: readonly Lane[],
    tracker: PacketTracker,
    pacing: PeerPacing,
    window: CongestionWindow,
    rtt: PeerRtt,
    stats: PeerStats,
  ) {
    this.lastSentAt = Number.NEGATIVE_INFINITY
    this.failed = false
    this.session = options.session
    this.cipher = options.cipher
    this.lanes = lanes
    this.sendOrder = sendOrder
    this.tracker = tracker
    this.pacing = pacing
    this.window = window
    this.rtt = rtt
    this.stats = stats
    this.mtu = options.mtu
    this.maxResends = options.maxResends
    this.keepalive = options.keepalive
    if (PacketWire.scratch.length < options.mtu) {
      PacketWire.scratch = new Uint8Array(options.mtu)
    }

    this.cursor = 0
    this.carried = []
  }

  /**
   * Builds every packet that's due, resends first, then new messages, then acks and keep-alives
   * @param now current time in ms
   * @param out gets each finished packet
   * @param force send a lone ack even for one packet
   */
  public pack(now: number, out: Uint8Array[], force: boolean): void {
    this.window.refill(now)
    if (
      this.pacing.flightBytes === 0 &&
      now - this.lastSentAt > this.rtt.timeout
    ) {
      this.pacing.rest()
    }

    this.catchUp(now, out)
    if (this.tracker.urgent.length > 0) this.resendUrgent(now, out)
    if (now >= this.rtt.nextResendAt) this.resend(now, out)
    for (const lane of this.sendOrder) this.fresh(lane, now, out)
    this.seal(now, out)

    const owed = this.tracker.ackPending && (force || this.tracker.unacked >= 2)
    if (owed || now - this.lastSentAt >= this.keepalive) {
      this.cursor = dataHeaderSize
      this.seal(now, out)
    }

    if (this.tracker.strays.length > 0) this.vouch(now, out)
  }

  /**
   * Acks packets that came in too fast for one ack to cover
   * @param now current time in ms
   * @param out gets each ack packet
   */
  private catchUp(now: number, out: Uint8Array[]): void {
    const tracker = this.tracker
    let sequence = tracker.overdue()
    while (sequence !== -1) {
      this.cursor = dataHeaderSize
      this.seal(now, out, sequence, tracker.around(sequence))
      sequence = tracker.overdue()
    }
  }

  /**
   * Resends reliable messages queued by packet loss
   * @param now current time in ms
   * @param out gets each finished packet
   */
  private resendUrgent(now: number, out: Uint8Array[]): void {
    const urgent = this.tracker.urgent
    const limited = this.window.rateLimited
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

      if (limited && this.window.tokens <= 0) {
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
          this.rtt.nextResendAt = Math.min(
            this.rtt.nextResendAt,
            now + this.rtt.wait(),
          )
        }

        return
      }

      this.append(message, true, now, out)
      this.stats.resends += 1
      sent = true
    }

    urgent.length = 0
    if (sent) {
      this.rtt.nextResendAt = Math.min(
        this.rtt.nextResendAt,
        now + this.rtt.wait(),
      )
    }
  }

  /**
   * Sends again anything that's gone unacked too long
   * @param now current time in ms
   * @param out gets each finished packet
   */
  private resend(now: number, out: Uint8Array[]): void {
    const limited = this.window.rateLimited
    const wait = this.rtt.wait()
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

        if (limited && this.window.tokens <= 0) {
          next = now
          continue
        }

        if (Number.isFinite(message.lastSent)) {
          expired = true
          this.pacing.blame(
            this.pacing.round - 2,
            message.payload.length + messageHeaderSize,
          )
        }

        this.append(message, true, now, out)
        this.stats.resends += 1
        sent = true
      }
    }

    if (expired) {
      this.window.cut(now)
      this.rtt.backOff(now, wait)
    }

    if (sent) next = Math.min(next, now + this.rtt.wait())
    this.rtt.nextResendAt = next
  }

  /**
   * Moves queued messages into packets, as far as the window allows
   * @param lane the lane to drain
   * @param now current time in ms
   * @param out gets each finished packet
   */
  private fresh(lane: Lane, now: number, out: Uint8Array[]): void {
    const limited = this.window.rateLimited
    const limit = this.window.limit
    let taken = 0
    for (
      let message = lane.peek();
      message !== undefined;
      message = lane.peek()
    ) {
      if (limited && this.window.tokens <= 0) break
      if (lane.reliable) {
        if (this.pacing.flightBytes >= this.pacing.flightLimit) {
          this.pacing.bound = true
          break
        }

        if (!lane.hasRoom(limit)) break
        lane.launch(message)
        this.pacing.flightBytes += message.payload.length + messageHeaderSize
      } else {
        lane.retire(message)
      }

      lane.dequeue()
      this.append(message, lane.reliable, now, out)
      if (!lane.reliable) lane.recycle(message)
      taken += 1
    }

    if (lane.reliable && taken > 0) {
      this.rtt.nextResendAt = Math.min(
        this.rtt.nextResendAt,
        now + this.rtt.timeout,
      )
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
    if (this.cursor + size + length > this.mtu) this.seal(now, out)
    if (this.cursor === 0) this.cursor = dataHeaderSize

    const scratch = PacketWire.scratch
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
    ByteBuf.copyBytes(message.payload, 0, scratch, offset, length)
    this.cursor = offset + length
    this.window.tokens -= size + length
    if (!reliable) return

    message.lastSent = now
    message.sends += 1
    const maxResends = this.lanes[message.lane]?.maxResends ?? this.maxResends
    if (message.sends > maxResends) this.failed = true
    this.carried.push(message)
  }

  /**
   * Acks late packets the usual ack can't cover
   * @param now current time in ms
   * @param out gets each ack packet
   */
  private vouch(now: number, out: Uint8Array[]): void {
    const strays = this.tracker.strays
    const newest = this.tracker.remoteSequence
    strays.sort(
      (first: number, second: number): number =>
        ((newest - first) & 0xffff) - ((newest - second) & 0xffff),
    )

    let covered = -1
    for (const stray of strays) {
      if (covered !== -1 && ((covered - stray) & 0xffff) <= 32) continue

      this.cursor = dataHeaderSize
      this.seal(now, out, stray, this.tracker.around(stray))
      covered = stray
    }

    strays.length = 0
  }

  /**
   * Finishes the open packet, if there is one
   * @param now current time in ms
   * @param out gets the packet
   * @param ack sequence to acknowledge
   * @param bits preceding arrival bitmask
   */
  private seal(
    now: number,
    out: Uint8Array[],
    ack: number = this.tracker.remoteSequence,
    bits: number = this.tracker.receivedBits,
  ): void {
    if (this.cursor === 0) return

    const scratch = PacketWire.scratch
    const sequence = this.tracker.nextSequence
    const session = this.session
    scratch[0] = PacketKind.data | (this.tracker.hasRemote ? ackFlag : 0)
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
        ? PacketWire.copyPacket(scratch, this.cursor)
        : cipher.seal(scratch, this.cursor)
    out.push(packet)
    this.stats.bytesSent += packet.length

    this.carried = this.tracker.recordSent(
      sequence,
      now,
      this.pacing.round,
      this.carried,
    )
    if (ack === this.tracker.remoteSequence) this.tracker.settle()
    this.cursor = 0
    this.lastSentAt = now
    this.stats.packetsSent += 1
  }

  /**
   * Copies a finished plain packet into an immutable slice from the bump slab
   * @param source scratch buffer holding the packet
   * @param length packet length in bytes
   */
  private static copyPacket(source: Uint8Array, length: number): Uint8Array {
    if (length > PacketWire.slabLimit) {
      const packet = PacketWire.allocate(length)
      ByteBuf.copyBytes(source, 0, packet, 0, length)
      return packet
    }

    if (PacketWire.slabOffset + length > PacketWire.slabSize) {
      PacketWire.slab = PacketWire.allocate(PacketWire.slabSize)
      PacketWire.slabOffset = 0
    }

    const start = PacketWire.slabOffset
    PacketWire.slabOffset = start + length
    const packet = PacketWire.slab.subarray(start, start + length)
    ByteBuf.copyBytes(source, 0, packet, 0, length)
    return packet
  }

  /**
   * Allocates an uninitialised byte array with Uint8Array slice semantics
   * @param size bytes to allocate
   */
  private static allocate(size: number): Uint8Array {
    const raw = Buffer.allocUnsafe(size)
    return new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength)
  }
}
