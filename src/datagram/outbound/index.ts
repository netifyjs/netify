import { ByteBuf } from '../../buffer/index.ts'
import { type Flushable, FlushScheduler } from '../../channel/flush/index.ts'
import type {
  Outbound,
  OutboundEvents,
  OutboundFactory,
  OutboundLimits,
} from '../../channel/outbound/index.ts'
import type { Transport } from '../../channel/transport/index.ts'
import { DatagramPacket, type PacketAddress } from '../packet/index.ts'
import { DatagramTransport } from '../transport/index.ts'

/**
 * Someone waiting for the socket to take a certain number of bytes
 */
type Waiter = {
  /**
   * Total written bytes that settle it
   */
  readonly target: number

  /**
   * The promise handed out
   */
  readonly result: PromiseWithResolvers<undefined>
}

/**
 * Packets waiting for a UDP socket, sent in batches per flush
 * @class
 */
export class DatagramOutbound implements Outbound, Flushable {
  /**
   * Starting ring capacity for queued packets
   */
  private static readonly initialCapacity = 16

  /**
   * Most packets handed to one sendMany
   */
  private static readonly batchLimit = 1024

  /**
   * Stands in for a packet that's gone
   */
  private static readonly gone: Uint8Array = new Uint8Array(0)

  /**
   * Socket the packets go to
   */
  private readonly transport: DatagramTransport

  /**
   * Water marks, cap and delay
   */
  private readonly limits: OutboundLimits

  /**
   * Who hears about writability and failures
   */
  private readonly events: OutboundEvents

  /**
   * Payloads waiting in the ring
   */
  private packets: Uint8Array[]

  /**
   * Targets lined up with packets
   */
  private recipients: (PacketAddress | null)[]

  /**
   * Whether each payload is lent for the read
   */
  private lent: boolean[]

  /**
   * Ring index of the oldest waiting packet
   */
  private head: number

  /**
   * Packets currently waiting in the ring
   */
  private count: number

  /**
   * Bitmask for wrapping ring indices
   */
  private mask: number

  /**
   * Waiting packets that are still lent
   */
  private lending: number

  /**
   * People waiting on flushed()
   */
  private readonly waiters: Waiter[]

  /**
   * Accounted bytes waiting in total, at least 1 per packet
   */
  private size: number

  /**
   * Exact payload bytes waiting in total
   */
  private actual: number

  /**
   * Accounted bytes the socket has taken, for settling waiters
   */
  private accounted: number

  /**
   * Bytes the socket has taken
   */
  private written: number

  /**
   * Whether it's below the high water mark
   */
  private writable: boolean

  /**
   * Whether a flush was asked for and not yet sent
   */
  private wanted: boolean

  /**
   * Whether the channel's own read is running
   */
  private inside: boolean

  /**
   * Whether a receive burst is open
   */
  private bursting: boolean

  /**
   * Whether the socket pushed back and a drain is due
   */
  private blocked: boolean

  /**
   * Error it stopped with, or null
   */
  private failure: Error | null

  /**
   * @param transport socket the packets go to
   * @param limits water marks, cap and delay
   * @param events who hears about writability and failures
   */
  public constructor(
    transport: DatagramTransport,
    limits: OutboundLimits,
    events: OutboundEvents,
  ) {
    this.transport = transport
    this.limits = limits
    this.events = events
    this.packets = []
    this.recipients = []
    this.lent = []
    this.head = 0
    this.count = 0
    this.mask = 0
    this.lending = 0
    this.waiters = []
    this.size = 0
    this.actual = 0
    this.accounted = 0
    this.written = 0
    this.writable = true
    this.wanted = false
    this.inside = false
    this.bursting = false
    this.blocked = false
    this.failure = null
  }

  /**
   * Builds one for a channel on a UDP socket
   * @param transport has to be a DatagramTransport
   * @param limits water marks, cap and delay
   * @param events who hears about writability and failures
   */
  public static readonly of: OutboundFactory = (
    transport: Transport,
    limits: OutboundLimits,
    events: OutboundEvents,
  ): DatagramOutbound => {
    if (!(transport instanceof DatagramTransport)) {
      throw new TypeError('Transport is not UDP')
    }

    const outbound = new DatagramOutbound(transport, limits, events)
    transport.attach(outbound)
    return outbound
  }

  /**
   * Whether it's below the high water mark
   */
  public get isWritable(): boolean {
    return this.writable
  }

  /**
   * Bytes waiting to go out
   */
  public get pendingBytes(): number {
    return this.size
  }

  /**
   * Bytes the socket has taken so far
   */
  public get writtenBytes(): number {
    return this.written
  }

  /**
   * Always empty, packets never stage
   */
  public get stagingBuffer(): Uint8Array {
    return DatagramOutbound.gone
  }

  /**
   * Queues a packet, or bytes for the connected peer
   * @param message a DatagramPacket, a ByteBuf or bytes
   */
  public write(message: unknown): void {
    if (message instanceof DatagramPacket) {
      this.add(message.content, message.recipient)
      return
    }

    if (message instanceof ByteBuf || message instanceof Uint8Array) {
      this.add(message, null)
      return
    }

    throw new TypeError('Message type is not supported')
  }

  /**
   * Queues raw bytes directly for a recipient without wrapping in a packet or ByteBuf
   * @param bytes payload bytes to send
   * @param recipient destination address, or null for the connected peer
   */
  public sendRaw(bytes: Uint8Array, recipient: PacketAddress | null): void {
    if (this.failure !== null) return
    if (recipient === null && !this.transport.isConnected) {
      throw new TypeError('Recipient is missing')
    }

    const weight = bytes.length === 0 ? 1 : bytes.length
    if (this.size + weight > this.limits.maxPendingBytes) {
      this.transport.lose(1)
      return
    }

    if (this.count === this.packets.length) this.grow()

    const slot = (this.head + this.count) & this.mask
    this.packets[slot] = bytes
    this.recipients[slot] = recipient
    this.lent[slot] = false
    this.count += 1
    this.actual += bytes.length
    this.resize(weight)
  }

  /**
   * Packets can't be written into directly
   */
  public reserve(): number {
    return -1
  }

  /**
   * Nothing is ever reserved
   */
  public commit(): void {
    return
  }

  /**
   * Asks for everything queued to go out, at the end of the read or turn
   */
  public flush(): void {
    if (this.failure !== null || this.size === 0) return

    if (this.limits.flushDelay > 0) {
      if (this.wanted) return
      this.wanted = true
      FlushScheduler.shared.later(this, this.limits.flushDelay)
      return
    }

    if (this.bursting) {
      this.wanted = true
      if (this.count >= DatagramOutbound.batchLimit) {
        this.send()
      }

      return
    }

    if (this.wanted) return
    this.wanted = true
    if (!this.inside) FlushScheduler.shared.schedule(this)
  }

  /**
   * Notes the start of a receive burst so flushes coalesce into one batch
   */
  public beginBurst(): void {
    this.bursting = true
  }

  /**
   * Finishes a receive burst and flushes everything queued during it
   */
  public endBurst(): void {
    this.bursting = false
    if (this.limits.flushDelay === 0) this.send()
    this.keep()
  }

  /**
   * Notes the channel's own read starting or ending, sending what it flushed
   * @param reading whether it's inside a read
   */
  public reading(reading: boolean): void {
    this.inside = reading
    if (reading) return

    if (this.limits.flushDelay === 0 && !this.bursting) this.send()
    this.keep()
  }

  /**
   * Sends right away what a flush asked for
   */
  public send(): void {
    if (!this.wanted) return

    this.wanted = false
    if (this.failure !== null || this.blocked) return

    this.push()
    if (!this.inside) this.keep()
  }

  /**
   * Carries on after the socket emptied
   */
  public drain(): void {
    if (!this.blocked) return

    this.blocked = false
    if (this.failure !== null) return

    this.push()
    this.keep()
  }

  /**
   * Settles once everything queued so far is out
   */
  public flushed(): Promise<void> {
    if (this.failure !== null) return Promise.reject(this.failure)
    if (this.size === 0) return Promise.resolve()

    const target = this.accounted + this.size
    const last = this.waiters.at(-1)
    if (last?.target === target) return last.result.promise

    const result = Promise.withResolvers<undefined>()
    this.waiters.push({ target, result })
    return result.promise
  }

  /**
   * Drops everything waiting and refuses later writes
   * @param error why it stopped
   */
  public fail(error: Error): void {
    if (this.failure !== null) return

    this.failure = error
    this.wanted = false
    FlushScheduler.shared.cancel(this)
    this.packets = []
    this.recipients = []
    this.lent = []
    this.head = 0
    this.count = 0
    this.mask = 0
    this.lending = 0
    this.size = 0
    this.actual = 0
    for (const waiter of this.waiters.splice(0)) waiter.result.reject(error)
  }

  /**
   * Queues one packet, dropping it if the queue is full
   * @param content the payload
   * @param recipient where it goes, or null for the connected peer
   */
  private add(
    content: ByteBuf | Uint8Array,
    recipient: PacketAddress | null,
  ): void {
    if (this.failure !== null) return
    if (recipient === null && !this.transport.isConnected) {
      throw new TypeError('Recipient is missing')
    }

    const bytes = content instanceof ByteBuf ? content.toUint8Array() : content
    const weight = bytes.length === 0 ? 1 : bytes.length
    if (this.size + weight > this.limits.maxPendingBytes) {
      this.transport.lose(1)
      return
    }

    const borrowed = content instanceof ByteBuf && content.sharesBacking
    const lent = borrowed && this.inside
    if (this.count === this.packets.length) this.grow()

    const slot = (this.head + this.count) & this.mask
    this.packets[slot] = borrowed && !lent ? bytes.slice() : bytes
    this.recipients[slot] = recipient
    this.lent[slot] = lent
    this.count += 1
    if (lent) this.lending += 1
    this.actual += bytes.length
    this.resize(weight)
  }

  /**
   * Hands queued packets to the socket in batches
   */
  private push(): void {
    while (this.count > 0 && this.failure === null) {
      const contiguous = this.packets.length - this.head
      const count = Math.min(
        this.count,
        contiguous,
        DatagramOutbound.batchLimit,
      )
      const sent = this.transport.sendBatch(
        this.packets,
        this.recipients,
        this.head,
        count,
      )
      if (sent < 0) {
        this.events.failed(
          Object.assign(new Error('Channel is closed'), { code: 'EPIPE' }),
        )
        return
      }

      this.consume(sent)
      if (sent < count) {
        this.blocked = true
        return
      }
    }
  }

  /**
   * Lets go of packets the socket took
   * @param count how many it took
   */
  private consume(count: number): void {
    if (count === 0) return

    const mask = this.mask
    let slot = this.head
    if (count === this.count) {
      const bytes = this.actual
      const weight = this.size
      for (let seen = 0; seen < count; seen++) {
        this.packets[slot] = DatagramOutbound.gone
        this.recipients[slot] = null
        this.lent[slot] = false
        slot = (slot + 1) & mask
      }

      this.head = 0
      this.count = 0
      this.lending = 0
      this.actual = 0
      this.advance(bytes, weight)
      return
    }

    let bytes = 0
    let weight = 0
    for (let seen = 0; seen < count; seen++) {
      const length = this.packets[slot]?.length ?? 0
      bytes += length
      weight += length === 0 ? 1 : length
      this.packets[slot] = DatagramOutbound.gone
      this.recipients[slot] = null
      if (this.lent[slot] === true) {
        this.lent[slot] = false
        this.lending -= 1
      }

      slot = (slot + 1) & mask
    }

    this.head = slot
    this.count -= count
    this.actual -= bytes
    this.advance(bytes, weight)
  }

  /**
   * Doubles the packet ring arrays and lays waiting entries out from slot zero
   */
  private grow(): void {
    const oldPackets = this.packets
    const oldRecipients = this.recipients
    const oldLent = this.lent
    const oldLength = oldPackets.length
    const nextLength =
      oldLength === 0 ? DatagramOutbound.initialCapacity : oldLength * 2
    const nextPackets = new Array<Uint8Array>(nextLength).fill(
      DatagramOutbound.gone,
    )
    const nextRecipients = new Array<PacketAddress | null>(nextLength).fill(
      null,
    )
    const nextLent = new Array<boolean>(nextLength).fill(false)
    const head = this.head
    const tail = oldLength - head

    for (let index = 0; index < tail; index++) {
      nextPackets[index] = oldPackets[head + index] ?? DatagramOutbound.gone
      nextRecipients[index] = oldRecipients[head + index] ?? null
      nextLent[index] = oldLent[head + index] ?? false
    }

    for (let index = 0; index < head; index++) {
      nextPackets[tail + index] = oldPackets[index] ?? DatagramOutbound.gone
      nextRecipients[tail + index] = oldRecipients[index] ?? null
      nextLent[tail + index] = oldLent[index] ?? false
    }

    this.packets = nextPackets
    this.recipients = nextRecipients
    this.lent = nextLent
    this.head = 0
    this.mask = nextLength - 1
  }

  /**
   * Counts bytes the socket took and settles anyone waiting on them
   * @param taken exact bytes the socket took
   * @param weight accounted bytes to release
   */
  private advance(taken: number, weight: number): void {
    this.written += taken
    this.accounted += weight
    this.resize(-weight)

    const waiters = this.waiters
    if (waiters.length === 0) return

    let settled = 0
    while (settled < waiters.length) {
      const waiter = waiters[settled]
      if (waiter === undefined || waiter.target > this.accounted) break

      waiter.result.resolve(undefined)
      settled += 1
    }

    if (settled > 0) waiters.splice(0, settled)
  }

  /**
   * Copies lent payloads still waiting so their owner can reuse them
   */
  private keep(): void {
    if (this.lending === 0) return

    const mask = this.mask
    let slot = this.head
    for (let seen = 0; seen < this.count; seen++) {
      const bytes = this.packets[slot]
      if (this.lent[slot] === true && bytes !== undefined) {
        this.packets[slot] = bytes.slice()
        this.lent[slot] = false
      }

      slot = (slot + 1) & mask
    }

    this.lending = 0
  }

  /**
   * Changes the waiting total and tells anyone who cares about the water marks
   * @param delta bytes added or taken away
   */
  private resize(delta: number): void {
    this.size += delta

    if (this.writable && this.size > this.limits.highWaterMark) {
      this.writable = false
      this.events.writability(false)
    } else if (!this.writable && this.size < this.limits.lowWaterMark) {
      this.writable = true
      this.events.writability(true)
    }
  }
}
