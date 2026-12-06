import { ByteBuf } from '../../buffer/index.ts'
import { protect, resolved } from '../resolved/index.ts'
import { QueueFullError } from './error/index.ts'
import type { Transport } from '../transport/index.ts'
import type { PacketAddress } from '../../datagram/packet/index.ts'

/**
 * Writes made between two flushes share one promise, which saves an allocation each
 */
type Batch = {
  /**
   * Resolves once every write in the batch has gone out
   */
  readonly result: PromiseWithResolvers<undefined>

  /**
   * Counts down as writes finish, resolves the batch at zero
   */
  remaining: number
}

/**
 * One write sitting in the queue
 */
type Entry = {
  /**
   * Shrinks from the front when the socket only takes part of it
   */
  bytes: Uint8Array

  /**
   * UDP target, null for streams and connected sockets
   */
  readonly recipient: PacketAddress | null

  /**
   * Who to tell when these bytes are written
   */
  readonly batch: Batch
}

/**
 * Backpressure limits and the hooks the buffer reports through
 */
export type OutboundOptions = {
  /**
   * Queued bytes at which the channel stops being writable
   */
  readonly highWaterMark: number

  /**
   * Queued bytes the buffer has to drop below before it's writable again
   */
  readonly lowWaterMark: number

  /**
   * Called on each flip with the new state
   */
  readonly onWritabilityChanged: (writable: boolean) => void

  /**
   * Only way to hear about a refused sync write, since there's no promise to reject
   */
  readonly onSyncRefused?: (error: Error) => void

  /**
   * Hard cap on queued bytes, writes past it fail
   */
  readonly maxPendingBytes: number

  /**
   * Milliseconds flushed stream writes wait to go out together, 0 for none
   */
  readonly flushDelay?: number
}

/**
 * Holds outgoing bytes until the socket has room, with water marks for backpressure
 * @class
 */
export class OutboundBuffer {
  /**
   * Reads under way on any channel right now
   */
  private static reads = 0

  /**
   * Buffers whose writes wait for the end of this event loop turn
   */
  private static readonly due: Set<OutboundBuffer> = new Set<OutboundBuffer>()

  /**
   * Whether the end of turn send is booked
   */
  private static booked = false

  /**
   * Sends every buffer that waited for the end of the turn
   */
  private static readonly sweep = (): void => {
    OutboundBuffer.booked = false

    for (const buffer of OutboundBuffer.due) {
      OutboundBuffer.due.delete(buffer)
      buffer.settle()
    }
  }

  /**
   * Buffers waiting to send, by delay
   */
  private static readonly waits: Map<number, Set<OutboundBuffer>> = new Map<
    number,
    Set<OutboundBuffer>
  >()

  /**
   * Sends every buffer that waited out one delay
   * @param delay how long they waited
   */
  private static readonly expire = (delay: number): void => {
    const waiting = OutboundBuffer.waits.get(delay)
    if (waiting === undefined) return
    OutboundBuffer.waits.delete(delay)

    for (const buffer of waiting) {
      if (!buffer.waiting) continue
      buffer.waiting = false
      buffer.held = false
      void buffer.send()
    }
  }

  /**
   * Dummy batch for sync writes, never settles and nobody awaits it
   */
  private static readonly voided: Batch = {
    result: Promise.withResolvers<undefined>(),
    remaining: 0,
  }

  /**
   * Cap on how much we copy together for a single socket write
   */
  private static readonly gatherLimit: number = 256 * 1024

  /**
   * Stands in for staging on a channel that hasn't staged a write
   */
  private static readonly unstaged: Uint8Array = new Uint8Array(0)

  /**
   * Size of the staging buffer once it's needed
   */
  public static readonly stagingSize = 64 * 1024

  /**
   * Biggest write that goes through staging
   */
  public static readonly stagingLimit = 4096

  /**
   * Size up to which scattered borrows are copied
   */
  private static readonly copyLimit = 1024

  /**
   * Most packets handed to one batched send
   */
  private static readonly batchLimit = 1024

  /**
   * Shared across all buffers, safe because gather and write happen in one go
   */
  private static readonly scratch: Uint8Array = new Uint8Array(
    OutboundBuffer.gatherLimit,
  )

  /**
   * Socket we hand bytes to
   */
  private readonly transport: Transport

  /**
   * Water marks and callbacks
   */
  private readonly options: OutboundOptions

  /**
   * Written but not flushed yet, so nothing's been sent
   */
  private unflushed: Entry[]

  /**
   * Flushed and waiting for the socket to take them
   */
  private flushed: Entry[]

  /**
   * Total bytes across both queues, checked against the water marks
   */
  private size: number

  /**
   * Bytes the socket has taken so far
   */
  private written: number

  /**
   * Last state we reported through onWritabilityChanged
   */
  private writable: boolean

  /**
   * Small sync writes copied straight in, so they need no entry or array of their own
   */
  private staging: Uint8Array

  /**
   * Where the open staged run starts
   */
  private stagedFrom: number

  /**
   * Bytes of staging in use
   */
  private stagedTo: number

  /**
   * Bytes queued by reference, or null
   */
  private lent: Uint8Array | null

  /**
   * Where the lent run starts
   */
  private lentFrom: number

  /**
   * Where the lent run ends
   */
  private lentTo: number

  /**
   * The newest batch somebody is waiting on, or null
   */
  private latest: Batch | null

  /**
   * Set while a send of this turn's datagrams is due
   */
  private deferred: boolean

  /**
   * True after small borrows stop lining up
   */
  private scattered: boolean

  /**
   * Set while a send of this turn's staged bytes is due
   */
  private held: boolean

  /**
   * Set while this buffer waits out its delay
   */
  private waiting: boolean

  /**
   * Milliseconds flushed writes wait, 0 for none
   */
  private readonly delay: number

  /**
   * True while a read is being handled
   */
  public reading: boolean

  /**
   * True while read complete runs
   */
  public completing: boolean

  /**
   * True while a burst of datagrams is still being read
   */
  public bursting: boolean

  /**
   * Sends this turn's staged bytes in one write
   */
  private readonly sooner: () => void

  /**
   * Sends this turn's datagrams together
   */
  private readonly later: () => void

  /**
   * Open batch for stream writes, cleared on flush
   */
  private batch: Batch | null

  /**
   * Set by fail, after which writes are refused
   */
  private closed: boolean

  /**
   * Why the buffer closed, or null
   */
  private failure: Error | null

  /**
   * Stops drain from re-entering itself through socket callbacks
   */
  private draining: boolean

  /**
   * The staging buffer, valid until the next reserve
   */
  public get stagingBuffer(): Uint8Array {
    return this.staging
  }

  /**
   * Makes room for a small sync write in staging, returns where to write it or -1 to take the normal path
   * @param size bytes about to be written
   */
  public reserve(size: number): number {
    if (this.closed || this.transport.datagram) return -1
    if (size > OutboundBuffer.stagingLimit) return -1
    if (this.size + size > this.options.maxPendingBytes) return -1
    if (this.lent !== null) this.seal()

    if (
      this.stagedFrom === this.stagedTo &&
      this.flushed.length === 0 &&
      this.unflushed.length === 0
    ) {
      this.stagedFrom = 0
      this.stagedTo = 0
    }
    if (this.stagedTo + size > this.staging.length) {
      this.seal()
      const busy = this.flushed.length > 0 || this.unflushed.length > 0
      if (busy || this.staging.length === 0) {
        this.staging = new Uint8Array(OutboundBuffer.stagingSize)
      }

      this.stagedFrom = 0
      this.stagedTo = 0
    }

    const offset = this.stagedTo
    this.stagedTo += size
    this.size += size
    return offset
  }

  /**
   * Queues bytes without copying them
   * @param source buffer the bytes live in
   * @param start where they begin
   * @param size how many
   */
  public borrow(source: Uint8Array, start: number, size: number): boolean {
    if (this.closed || this.transport.datagram) return false
    if (this.size + size > this.options.maxPendingBytes) return false
    if (this.delay > 0) return this.stage(source, start, size)

    if (this.lent === source && this.lentTo === start) {
      this.lentTo = start + size
    } else if (
      size <= OutboundBuffer.copyLimit &&
      this.absorb(source, start, size)
    ) {
      return true
    } else {
      this.seal()
      this.lent = source
      this.lentFrom = start
      this.lentTo = start + size
    }

    this.size += size
    this.commit()
    return true
  }

  /**
   * Copies a small out of line borrow, or false
   * @param source buffer the bytes live in
   * @param start where they begin
   * @param size how many
   */
  private absorb(source: Uint8Array, start: number, size: number): boolean {
    const lent = this.lent
    if (lent === null) return this.scattered && this.stage(source, start, size)

    const from = this.lentFrom
    const held = this.lentTo - from
    if (held > OutboundBuffer.copyLimit) return false

    this.lent = null
    this.size -= held
    if (!this.stage(lent, from, held)) {
      this.lent = lent
      this.size += held
      return false
    }

    this.scattered = true
    return this.stage(source, start, size)
  }

  /**
   * Copies bytes into staging, false if they don't fit
   * @param source buffer the bytes live in
   * @param start where they begin
   * @param size how many
   */
  private stage(source: Uint8Array, start: number, size: number): boolean {
    const offset = this.reserve(size)
    if (offset < 0) return false

    ByteBuf.copyBytes(source, start, this.staging, offset, size)
    this.commit()
    return true
  }

  /**
   * Rechecks writability for a filled reservation and hands back what it didn't use
   * @param unused bytes at the end of the reservation that were not written
   */
  public commit(unused = 0): void {
    if (unused > 0) {
      const back = Math.min(unused, this.stagedTo - this.stagedFrom)
      this.stagedTo -= back
      this.size -= back
    }

    if (this.writable && this.size > this.options.highWaterMark) {
      this.writable = false
      this.options.onWritabilityChanged(false)
    }
  }

  /**
   * Turns the open staged run into one entry, so later writes queue behind it
   */
  private seal(): void {
    if (this.stagedTo !== this.stagedFrom) {
      this.unflushed.push({
        bytes: this.staging.subarray(this.stagedFrom, this.stagedTo),
        recipient: null,
        batch: OutboundBuffer.voided,
      })
      this.stagedFrom = this.stagedTo
    }

    const lent = this.lent
    if (lent === null) return

    this.unflushed.push({
      bytes: lent.subarray(this.lentFrom, this.lentTo),
      recipient: null,
      batch: OutboundBuffer.voided,
    })
    this.lent = null
  }

  /**
   * Starts empty and writable
   * @param transport where bytes end up
   * @param options water marks and callbacks
   */
  public constructor(transport: Transport, options: OutboundOptions) {
    this.transport = transport
    this.options = options
    this.unflushed = []
    this.flushed = []
    this.size = 0
    this.written = 0
    this.writable = true
    this.staging = OutboundBuffer.unstaged
    this.stagedFrom = 0
    this.stagedTo = 0
    this.lent = null
    this.lentFrom = 0
    this.lentTo = 0
    this.latest = null
    this.deferred = false
    this.later = (): void => {
      this.deferred = false
      this.drain()
    }
    this.held = false
    this.waiting = false
    this.delay = options.flushDelay ?? 0
    this.scattered = false
    this.reading = false
    this.completing = false
    this.bursting = false
    this.sooner = (): void => {
      this.settle()
    }
    this.batch = null
    this.closed = false
    this.failure = null
    this.draining = false
  }

  /**
   * False while too much is queued to write
   */
  public get isWritable(): boolean {
    return this.writable
  }

  /**
   * Bytes the socket has taken since the channel opened
   */
  public get writtenBytes(): number {
    return this.written
  }

  /**
   * Bytes queued and not yet taken by the socket
   */
  public get pendingBytes(): number {
    return this.size
  }

  /**
   * Holds the bytes until the next flush, the promise settles once they're sent
   * @param bytes what to send
   * @param recipient UDP target, or null
   * @param discard skip the promise for a sync write
   */
  public add(
    bytes: Uint8Array,
    recipient: PacketAddress | null = null,
    discard = false,
  ): Promise<void> {
    this.seal()
    if (this.closed) {
      return discard
        ? resolved
        : Promise.reject(this.failure ?? new Error('Channel is closed'))
    }

    if (this.size + bytes.length > this.options.maxPendingBytes) {
      const error = new QueueFullError()
      if (!discard) return Promise.reject(error)
      this.options.onSyncRefused?.(error)
      return resolved
    }

    if (discard) {
      this.unflushed.push({ bytes, recipient, batch: OutboundBuffer.voided })
      this.resize(bytes.length)
      return resolved
    }

    const batch = this.join()
    batch.remaining += 1
    this.latest = batch
    this.unflushed.push({ bytes, recipient, batch })
    this.resize(bytes.length)
    return batch.result.promise
  }

  /**
   * Hands everything queued so far to the socket
   */
  public flush(): Promise<void> {
    const last = this.latest
    if (!this.hold()) return this.send()

    if (last === null || last.remaining === 0) return resolved
    return last.result.promise
  }

  /**
   * Sends anything held for the end of this turn
   */
  public settle(): void {
    if (!this.held || this.waiting) return
    this.held = false

    if (this.transport.datagram) this.drain()
    else void this.send()
  }

  /**
   * Sends everything queued, flushed or not
   */
  public release(): void {
    this.held = false
    this.waiting = false
    void this.send()
  }

  /**
   * Schedules one write of this turn's bytes, true if they can wait
   */
  private hold(): boolean {
    if (this.closed || this.draining || this.transport.datagram) return false
    if (this.delay > 0) return this.wait()
    if (this.completing) return false
    if (this.lent !== null) {
      if (!this.reading) return false
    } else if (
      this.stagedTo === this.stagedFrom &&
      this.unflushed.length === 0
    ) {
      return false
    }

    if (this.held) return true
    this.held = true

    if (this.reading) return true
    if (OutboundBuffer.reads === 0) {
      queueMicrotask(this.sooner)
      return true
    }

    OutboundBuffer.due.add(this)
    if (!OutboundBuffer.booked) {
      OutboundBuffer.booked = true
      setImmediate(OutboundBuffer.sweep)
    }

    return true
  }

  /**
   * Waits out the delay, true if there's anything to send
   */
  private wait(): boolean {
    if (this.stagedTo === this.stagedFrom && this.unflushed.length === 0) {
      return false
    }

    if (this.waiting) return true
    this.held = true
    this.waiting = true

    const delay = this.delay
    const waiting = OutboundBuffer.waits.get(delay)
    if (waiting !== undefined) {
      waiting.add(this)
      return true
    }

    OutboundBuffer.waits.set(delay, new Set<OutboundBuffer>([this]))
    setTimeout(OutboundBuffer.expire, delay, delay)
    return true
  }

  /**
   * Notes that a channel started reading
   */
  public static enter(): void {
    OutboundBuffer.reads += 1
  }

  /**
   * Notes that a channel finished reading
   */
  public static leave(): void {
    OutboundBuffer.reads -= 1
  }

  /**
   * Hands everything queued so far to the socket right now
   */
  private send(): Promise<void> {
    this.scattered = false
    if (this.flushLent()) return resolved
    if (this.flushStaged()) return resolved

    this.seal()
    if (this.flushed.length === 0) {
      const empty = this.flushed
      this.flushed = this.unflushed
      this.unflushed = empty
    } else {
      for (const entry of this.unflushed) this.flushed.push(entry)
      this.unflushed.length = 0
    }

    this.batch = null

    const last = this.latest
    if (!this.transport.datagram) this.drain()
    else if (this.bursting) this.held = true
    else if (!this.deferred) {
      this.deferred = true
      queueMicrotask(this.later)
    }

    if (last === null || last.remaining === 0) return resolved
    return last.result.promise
  }

  /**
   * Sends the lent run straight from its source
   */
  private flushLent(): boolean {
    const lent = this.lent
    const transport = this.transport
    if (lent === null || this.closed || this.draining) return false
    if (this.stagedTo !== this.stagedFrom) return false
    if (this.unflushed.length > 0 || this.flushed.length > 0) return false
    if (transport.writeRange === undefined) return false

    const from = this.lentFrom
    const size = this.lentTo - from
    let written: number
    try {
      written = transport.writeRange(lent, from, size)
    } catch {
      return false
    }

    if (written < 0) {
      this.fail(OutboundBuffer.gone())
      return true
    }

    this.written += written
    this.batch = null
    this.resize(-written)
    if (written === size) {
      this.lent = null
      return true
    }

    this.lentFrom = from + written
    return false
  }

  /**
   * Writes the staged run straight from staging when nothing else is queued, true if it all went
   */
  private flushStaged(): boolean {
    const from = this.stagedFrom
    const size = this.stagedTo - from
    const transport = this.transport
    if (size === 0 || this.closed || this.draining) return false
    if (this.unflushed.length > 0 || this.flushed.length > 0) return false
    if (transport.writeRange === undefined) return false

    let written: number
    try {
      written = transport.writeRange(this.staging, from, size)
    } catch {
      return false
    }

    if (written < 0) {
      this.fail(OutboundBuffer.gone())
      return true
    }

    this.stagedFrom = from + written
    this.written += written
    this.batch = null
    this.resize(-written)
    return written === size
  }

  /**
   * Called again whenever the socket says it has room
   */
  public drain(): void {
    if (this.draining || this.closed) return
    this.draining = true

    try {
      this.write()
    } finally {
      this.draining = false
    }
  }

  /**
   * Closes the buffer for good and rejects anything still waiting
   * @param error what every pending write gets rejected with
   */
  public fail(error: Error): void {
    if (this.closed) return
    this.closed = true
    this.waiting = false
    this.failure = error
    this.stagedFrom = this.stagedTo
    this.lent = null
    this.latest = null

    const batches = new Set<Batch>()
    for (const entry of this.flushed) batches.add(entry.batch)
    for (const entry of this.unflushed) batches.add(entry.batch)
    batches.delete(OutboundBuffer.voided)
    this.flushed.length = 0
    this.unflushed = []
    this.batch = null
    this.size = 0
    for (const batch of batches) batch.result.reject(error)
  }

  /**
   * Keeps going until the queue's empty or the socket pushes back
   */
  private write(): void {
    if (this.transport.datagram && this.transport.writeBatch !== undefined) {
      this.writeDatagrams()
      return
    }

    while (this.flushed.length > 0 && !this.closed) {
      const gathered = this.transport.datagram ? 0 : this.gather()
      const progressed =
        gathered === 0 ? this.writeOne() : this.writeMany(gathered)
      if (!progressed) return
    }
  }

  /**
   * Sends flushed packets in batches, one system call each
   */
  private writeDatagrams(): void {
    while (this.flushed.length > 0 && !this.closed) {
      const flushed = this.flushed
      const count = Math.min(flushed.length, OutboundBuffer.batchLimit)
      const packets =
        count === flushed.length ? flushed : flushed.slice(0, count)

      let sent: number
      try {
        sent = this.transport.writeBatch?.(packets) ?? -1
      } catch {
        if (!this.writeOne()) return
        continue
      }

      if (sent < 0) {
        this.fail(OutboundBuffer.gone())
        return
      }

      let bytes = 0
      for (let index = 0; index < sent; index++) {
        const entry = flushed[index]
        if (entry === undefined) break
        bytes += entry.bytes.length
        OutboundBuffer.settle(entry)
      }

      this.resize(-bytes)
      this.written += bytes
      if (sent === flushed.length) flushed.length = 0
      else flushed.splice(0, sent)
      if (sent < count) return
    }
  }

  /**
   * The error for a socket its peer already closed
   */
  private static gone(): Error {
    return Object.assign(new Error('Channel is closed'), { code: 'EPIPE' })
  }

  /**
   * Used for datagrams and big entries, true if it all went and we can keep going
   */
  private writeOne(): boolean {
    const entry = this.flushed[0]
    if (entry === undefined) return false

    const written = this.attempt(entry)
    if (written === null) return true
    if (written < 0) {
      this.fail(OutboundBuffer.gone())
      return false
    }

    const complete = written >= entry.bytes.length
    this.consume(written)
    return complete
  }

  /**
   * One syscall for lots of small writes, true if the socket took all of it
   * @param size bytes gathered
   */
  private writeMany(size: number): boolean {
    const transport = this.transport
    const scratch = OutboundBuffer.scratch

    let written: number
    try {
      written =
        transport.writeRange === undefined
          ? transport.write(scratch.subarray(0, size), null)
          : transport.writeRange(scratch, 0, size)
    } catch (cause) {
      this.fail(new Error('Write was refused', { cause }))
      return false
    }

    if (written < 0) {
      this.fail(OutboundBuffer.gone())
      return false
    }

    this.consume(written)
    return written >= size
  }

  /**
   * Packs entries into the scratch buffer, or 0
   */
  private gather(): number {
    const first = this.flushed[0]
    const second = this.flushed[1]
    if (first === undefined || second === undefined) return 0
    if (first.bytes.length + second.bytes.length > OutboundBuffer.gatherLimit) {
      return 0
    }

    let size = 0
    for (const entry of this.flushed) {
      if (size + entry.bytes.length > OutboundBuffer.gatherLimit) break
      OutboundBuffer.scratch.set(entry.bytes, size)
      size += entry.bytes.length
    }

    return size
  }

  /**
   * Drops fully written entries and trims a partly written one
   * @param written how many bytes the socket took
   */
  private consume(written: number): void {
    let remaining = written
    let done = 0

    for (const entry of this.flushed) {
      if (remaining < entry.bytes.length) {
        if (remaining > 0) entry.bytes = entry.bytes.subarray(remaining)
        break
      }

      remaining -= entry.bytes.length
      done += 1
    }

    this.resize(-written)
    this.written += written
    for (let index = 0; index < done; index++) {
      const entry = this.flushed[index]
      if (entry !== undefined) OutboundBuffer.settle(entry)
    }

    if (done === this.flushed.length) this.flushed.length = 0
    else this.flushed.splice(0, done)
  }

  /**
   * Null if the transport threw, in which case only that entry is dropped
   * @param entry the head of the flushed queue
   */
  private attempt(entry: Entry): number | null {
    try {
      return this.transport.write(entry.bytes, entry.recipient)
    } catch (cause) {
      this.flushed.shift()
      this.resize(-entry.bytes.length)
      const error = new Error('Write was refused', { cause })
      if (entry.batch === OutboundBuffer.voided)
        this.options.onSyncRefused?.(error)
      else entry.batch.result.reject(error)
      return null
    }
  }

  /**
   * Reuses the open batch on streams, datagrams get a fresh one every time
   */
  private join(): Batch {
    if (this.batch !== null) return this.batch

    const batch: Batch = {
      result: Promise.withResolvers<undefined>(),
      remaining: 0,
    }
    void protect(batch.result.promise)
    if (!this.transport.datagram) this.batch = batch
    return batch
  }

  /**
   * Ticks the batch down and resolves it on the last write, void ones are skipped
   * @param entry one that's fully written
   */
  private static settle(entry: Entry): void {
    if (entry.batch === OutboundBuffer.voided) return
    entry.batch.remaining -= 1

    if (entry.batch.remaining === 0) entry.batch.result.resolve(undefined)
  }

  /**
   * Updates the byte count and reports if we crossed a water mark
   * @param delta bytes added, negative when written
   */
  private resize(delta: number): void {
    this.size += delta

    if (this.writable && this.size > this.options.highWaterMark) {
      this.writable = false
      this.options.onWritabilityChanged(false)
    } else if (!this.writable && this.size < this.options.lowWaterMark) {
      this.writable = true
      this.options.onWritabilityChanged(true)
    }
  }
}
