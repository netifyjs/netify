import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import { ByteBuf } from '../../../buffer/bytes/index.ts'
import { type Flushable, FlushScheduler } from '../../flush/index.ts'
import type { Transport } from '../../transport/contract/index.ts'
import type { OwnedTransport } from '../../transport/owned/index.ts'
import type { StagingArena } from '../arena/index.ts'
import type { Outbound } from '../contract/index.ts'
import { QueueFullError } from '../error/index.ts'
import type { OutboundEvents } from '../events/index.ts'
import type { OutboundLimits } from '../limits/index.ts'
import type { FlushWaiter } from '../waiter/index.ts'
import { FlushWaiters } from '../waiters/index.ts'

/**
 * Transport guaranteed to expose cork and uncork
 */
export type CorkTransport = Transport & {
  /**
   * Buffers subsequent writes into one syscall batch
   */
  cork(): void

  /**
   * Flushes a buffered batch of writes
   */
  uncork(): void
}

/**
 * Transport guaranteed to expose writeRange
 */
export type RangeTransport = Transport & {
  /**
   * Sends part of an array without making a view of it
   * @param bytes the array
   * @param offset where to start
   * @param length how many bytes
   */
  writeRange(bytes: Uint8Array, offset: number, length: number): number
}

/**
 * Who else can touch a queued piece
 */
export type PieceHold = 'plain' | 'lent' | 'shared'

/**
 * Bytes waiting for a stream socket, in order
 * @class
 */
export abstract class OutboundQueue implements Outbound, Flushable {
  /**
   * Size of each shared staging slab
   */
  public static readonly stagingSize = 64 * 1024

  /**
   * Largest write copied into staging
   */
  public static readonly stagingLimit = 4096

  /**
   * Starting ring capacity for queued pieces
   */
  private static readonly initialCapacity = 16

  /**
   * Ring storage every outbound starts on
   */
  private static readonly noBytes: Uint8Array[] = []

  /**
   * Arena column every outbound starts on
   */
  private static readonly noArenas: (StagingArena | null)[] = []

  /**
   * Hold column every outbound starts on
   */
  private static readonly noHolds: PieceHold[] = []

  /**
   * Staging before any write
   */
  protected static readonly unstaged: Uint8Array = new Uint8Array(0)

  /**
   * Water marks, cap and delay
   */
  protected readonly limits: OutboundLimits

  /**
   * Maximum queued bytes eligible for direct borrowed writes
   */
  private readonly directBorrowLimit: number

  /**
   * Who hears about writability and failures
   */
  protected readonly events: OutboundEvents

  /**
   * Byte slices waiting in the ring
   */
  protected entryBytes: Uint8Array[]

  /**
   * Staging slabs lined up with entryBytes
   */
  protected entryArenas: (StagingArena | null)[]

  /**
   * Holds lined up with entryBytes
   */
  protected entryHolds: PieceHold[]

  /**
   * Ring index of the oldest waiting piece
   */
  protected head: number

  /**
   * Pieces currently waiting in the ring
   */
  protected count: number

  /**
   * Bitmask for wrapping ring indices
   */
  protected mask: number

  /**
   * People waiting on flushed()
   */
  private readonly waiters: FlushWaiter[]

  /**
   * Slab holding the open staged run
   */
  protected staging: Uint8Array

  /**
   * Slab the open run lives in, or null
   */
  protected arena: StagingArena | null

  /**
   * Where the open staged run starts
   */
  protected stagedFrom: number

  /**
   * Where the open staged run ends
   */
  protected stagedTo: number

  /**
   * Sole pending shared frame waiting without a ring entry, or null
   */
  protected sharedBytes: Uint8Array | null

  /**
   * Leading borrowed array preceding borrowedBytes, or null
   */
  protected prefixBytes: Uint8Array | null

  /**
   * Where the leading borrowed run starts
   */
  protected prefixFrom: number

  /**
   * Where the leading borrowed run ends
   */
  protected prefixTo: number

  /**
   * Array the open borrowed run points into, or null
   */
  protected borrowedBytes: Uint8Array | null

  /**
   * Where the open borrowed run starts
   */
  protected borrowedFrom: number

  /**
   * Where the open borrowed run ends
   */
  protected borrowedTo: number

  /**
   * Queued entries still lent from the current read
   */
  protected lending: number

  /**
   * Bytes waiting in total
   */
  protected size: number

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
   * Whether the socket refused bytes and a drain is due
   */
  protected blocked: boolean

  /**
   * Error it stopped with, or null
   */
  protected failure: Error | null

  /**
   * Socket the bytes go to
   */
  private readonly transport: Transport

  /**
   * Transport cast to RangeTransport if writeRange is present, or null
   */
  private readonly rangeTransport: RangeTransport | null

  /**
   * Transport cast to OwnedTransport if writeOwned is present, or null
   */
  protected readonly ownedTransport: OwnedTransport | null

  /**
   * Transport cast to CorkTransport if cork and uncork are present, or null
   */
  private readonly corkTransport: CorkTransport | null

  /**
   * @param transport socket the bytes go to
   * @param limits water marks, cap and delay
   * @param events who hears about writability and failures
   */
  protected constructor(
    transport: Transport,
    limits: OutboundLimits,
    events: OutboundEvents,
  ) {
    this.transport = transport
    this.rangeTransport =
      transport.writeRange !== undefined ? (transport as RangeTransport) : null
    this.ownedTransport =
      transport.writeOwned !== undefined ? (transport as OwnedTransport) : null
    this.corkTransport =
      transport.cork !== undefined && transport.uncork !== undefined
        ? (transport as CorkTransport)
        : null
    this.limits = limits
    this.directBorrowLimit = Math.min(
      limits.highWaterMark,
      limits.maxPendingBytes,
    )
    this.events = events
    this.entryBytes = OutboundQueue.noBytes
    this.entryArenas = OutboundQueue.noArenas
    this.entryHolds = OutboundQueue.noHolds
    this.head = 0
    this.count = 0
    this.mask = 0
    this.waiters = []
    this.staging = OutboundQueue.unstaged
    this.arena = null
    this.stagedFrom = 0
    this.stagedTo = 0
    this.sharedBytes = null
    this.prefixBytes = null
    this.prefixFrom = 0
    this.prefixTo = 0
    this.borrowedBytes = null
    this.borrowedFrom = 0
    this.borrowedTo = 0
    this.lending = 0
    this.size = 0
    this.written = 0
    this.writable = true
    this.wanted = false
    this.inside = false
    this.blocked = false
    this.failure = null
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
   * Array that reserved room points into
   */
  public get stagingBuffer(): Uint8Array {
    return this.staging
  }

  /**
   * Makes room in the staging slab and says where it starts, or -1
   * @param size bytes wanted
   */
  public abstract reserve(size: number): number

  /**
   * Queues bytes or a buffer's readable part
   * @param message what the head was given
   */
  public write(message: unknown): void {
    if (message instanceof ByteBuf) {
      this.add(
        message.array,
        message.arrayOffset + message.readerIndex,
        message.readableBytes,
        true,
      )
      return
    }

    if (!(message instanceof Uint8Array)) {
      throw new TypeError('Message type is not supported')
    }

    this.add(message, 0, message.length, false)
  }

  /**
   * Queues a borrowed byte range directly from an active read buffer
   * @param source array the bytes live in
   * @param start where they begin
   * @param length how many there are
   */
  public writeBorrowedRange(
    source: Uint8Array,
    start: number,
    length: number,
  ): void {
    const nextSize = this.size + length
    if (
      this.inside &&
      this.failure === null &&
      length > 0 &&
      nextSize <= this.directBorrowLimit
    ) {
      if (this.borrowedBytes === source && this.borrowedTo === start) {
        this.borrowedTo = start + length
        this.size = nextSize
        return
      }

      if (
        this.count === 0 &&
        this.arena === null &&
        this.stagedTo === this.stagedFrom &&
        this.sharedBytes === null &&
        this.prefixBytes === null
      ) {
        if (this.borrowedBytes !== null) {
          this.prefixBytes = this.borrowedBytes
          this.prefixFrom = this.borrowedFrom
          this.prefixTo = this.borrowedTo
        }

        this.borrowedBytes = source
        this.borrowedFrom = start
        this.borrowedTo = start + length
        this.size = nextSize
        return
      }
    }

    this.add(source, start, length, true)
  }

  /**
   * Queues an immutable byte array by reference without staging
   * @param bytes shared frame bytes
   */
  public writeShared(bytes: Uint8Array): void {
    const length = bytes.length
    if (this.failure !== null || length === 0) return
    if (this.size + length > this.limits.maxPendingBytes) {
      this.events.failed(new QueueFullError())
      return
    }

    if (this.size === 0) {
      this.sharedBytes = bytes
      this.resize(length)
      return
    }

    this.seal()
    this.enqueue(bytes, null, 'shared')
    this.resize(length)
  }

  /**
   * Queues what was written into reserved room
   * @param unused bytes of the room left over
   */
  public commit(unused = 0): void {
    if (unused > 0) {
      const back = Math.min(unused, this.stagedTo - this.stagedFrom)
      this.rewind(back)
      this.stagedTo -= back
      this.size -= back
      if (this.stagedTo === this.stagedFrom) {
        this.close()
        return
      }
    }

    if (this.writable && this.size > this.limits.highWaterMark) {
      this.writable = false
      this.events.writability(false)
    }
  }

  /**
   * Asks for everything queued to go out, at the end of the read or turn
   */
  public flush(): void {
    if (this.failure !== null || this.size === 0 || this.wanted) return

    this.wanted = true
    if (this.limits.flushDelay > 0) {
      FlushScheduler.shared.later(this, this.limits.flushDelay)
      return
    }

    if (!this.inside) FlushScheduler.shared.schedule(this)
  }

  /**
   * Notes the channel's own read starting or ending, sending what it flushed
   * @param reading whether it's inside a read
   */
  public reading(reading: boolean): void {
    this.inside = reading
    if (reading) return

    if (this.limits.flushDelay === 0) this.send()
    if (
      this.prefixBytes !== null ||
      this.borrowedBytes !== null ||
      this.lending > 0
    ) {
      this.keep()
    }
  }

  /**
   * Sends right away what a flush asked for
   */
  public send(): void {
    if (!this.wanted) return

    this.wanted = false
    if (this.failure !== null || this.blocked) return

    this.push()
    if (
      !this.inside &&
      (this.prefixBytes !== null ||
        this.borrowedBytes !== null ||
        this.lending > 0)
    ) {
      this.keep()
    }
  }

  /**
   * Carries on after the socket emptied
   */
  public drain(): void {
    if (!this.blocked) return

    this.blocked = false
    if (this.failure !== null) return

    this.push()
  }

  /**
   * Settles once everything queued so far is out
   */
  public flushed(): Promise<void> {
    if (this.failure !== null) return Promise.reject(this.failure)
    if (this.size === 0) return Promise.resolve()

    return FlushWaiters.shared.enqueue(this.waiters, this.written + this.size)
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
    this.close()

    const mask = this.mask
    let slot = this.head
    for (let seen = 0; seen < this.count; seen++) {
      this.entryArenas[slot]?.release()
      slot = (slot + 1) & mask
    }

    this.entryBytes = OutboundQueue.noBytes
    this.entryArenas = OutboundQueue.noArenas
    this.entryHolds = OutboundQueue.noHolds
    this.head = 0
    this.count = 0
    this.mask = 0
    this.sharedBytes = null
    this.dropPrefix()
    this.dropBorrowed()
    this.lending = 0
    this.size = 0
    FlushWaiters.shared.rejectAll(this.waiters, error)
  }

  /**
   * Copies small writes into staging and queues large ones as they are
   * @param source array the bytes live in
   * @param start where they begin
   * @param length how many there are
   * @param borrowed whether the bytes go back to their owner after the read
   */
  private add(
    source: Uint8Array,
    start: number,
    length: number,
    borrowed: boolean,
  ): void {
    if (this.failure !== null || length === 0) return
    if (this.size + length > this.limits.maxPendingBytes) {
      this.events.failed(new QueueFullError())
      return
    }

    if (borrowed && this.inside) {
      this.borrow(source, start, length)
      return
    }

    const offset =
      length <= OutboundQueue.stagingLimit ? this.reserve(length) : -1
    if (offset >= 0) {
      if (start === 0 && length === source.length && length >= 24) {
        this.staging.set(source, offset)
      } else {
        ByteBuf.copyBytes(source, start, this.staging, offset, length)
      }

      this.commit()
      return
    }

    this.seal()
    const view =
      start === 0 && length === source.length
        ? source
        : source.subarray(start, start + length)
    this.enqueue(
      borrowed ? RuntimeBytesHelper.copyOf(view) : view,
      null,
      borrowed ? 'shared' : 'plain',
    )

    this.resize(length)
  }

  /**
   * Queues bytes of the running read by reference, joining them to the open run if they follow on
   * @param source array the bytes live in
   * @param start where they begin
   * @param length how many there are
   */
  private borrow(source: Uint8Array, start: number, length: number): void {
    if (this.borrowedBytes !== source || this.borrowedTo !== start) {
      if (
        this.count === 0 &&
        this.arena === null &&
        this.stagedTo === this.stagedFrom &&
        this.sharedBytes === null &&
        this.prefixBytes === null &&
        this.borrowedBytes !== null
      ) {
        this.prefixBytes = this.borrowedBytes
        this.prefixFrom = this.borrowedFrom
        this.prefixTo = this.borrowedTo
      } else {
        this.seal()
      }

      this.borrowedBytes = source
      this.borrowedFrom = start
    }

    this.borrowedTo = start + length
    this.resize(length)
  }

  /**
   * Hands queued bytes to the socket while it takes them
   */
  protected push(): void {
    if (this.count === 0) {
      if (this.prefixBytes !== null && this.borrowedBytes !== null) {
        this.pushPair(this.prefixBytes, this.borrowedBytes)
      } else if (this.borrowedBytes !== null) {
        this.pushBorrowed(this.borrowedBytes)
      } else if (this.sharedBytes !== null) {
        this.pushShared(this.sharedBytes)
      } else {
        this.pushStaged()
      }

      return
    }

    this.seal()
    this.pushQueue()
  }

  /**
   * Sends sealed ring entries
   */
  protected pushQueue(): void {
    const corkTransport = this.corkTransport
    if (this.count > 1 && corkTransport !== null) {
      corkTransport.cork()
      try {
        this.drainQueue()
      } finally {
        corkTransport.uncork()
      }

      return
    }

    this.drainQueue()
  }

  /**
   * Drains queued ring entries to the socket
   */
  private drainQueue(): void {
    while (this.count > 0 && this.failure === null) {
      const head = this.entryBytes[this.head]
      if (head === undefined || !this.offer(head)) return
    }
  }

  /**
   * Writes a single shared frame straight to the socket
   * @param bytes immutable shared payload
   */
  protected pushShared(bytes: Uint8Array): void {
    const length = bytes.length
    const ownedTransport = this.ownedTransport
    const taken =
      ownedTransport !== null
        ? this.attemptOwned(ownedTransport, bytes)
        : this.attempt(bytes, 0, length)
    if (taken < 0) return

    this.sharedBytes = null
    if (taken === length) {
      this.advance(taken)
      return
    }

    this.enqueue(taken === 0 ? bytes : bytes.subarray(taken), null, 'shared')
    this.advance(taken)
    this.block()
  }

  /**
   * Writes the open staged run alone, straight from the slab
   */
  private pushStaged(): void {
    const from = this.stagedFrom
    const length = this.stagedTo - from
    if (length === 0) return

    const taken = this.offerStaged(from, length)
    if (taken < 0) return

    if (taken === length) {
      this.close()
      this.advance(taken)
      return
    }

    this.stagedFrom = from + taken
    this.advance(taken)
    this.block()
  }

  /**
   * Writes the open borrowed run alone, straight from the read's bytes
   * @param bytes array the run points into
   */
  protected pushBorrowed(bytes: Uint8Array): void {
    const from = this.borrowedFrom
    const length = this.borrowedTo - from
    const taken = this.attempt(bytes, from, length)
    if (taken < 0) return

    if (taken === length) {
      this.dropBorrowed()
      this.advance(taken)
      return
    }

    this.borrowedFrom = from + taken
    this.advance(taken)
    this.block()
  }

  /**
   * Hands owned immutable bytes to the socket and says how much it took, or -1
   * @param transport socket supporting zero-copy owned writes
   * @param bytes immutable array to send
   */
  protected attemptOwned(transport: OwnedTransport, bytes: Uint8Array): number {
    let taken: number
    try {
      taken = transport.writeOwned(bytes)
    } catch (cause) {
      this.events.failed(new Error('Write was refused', { cause }))
      return -1
    }

    if (taken >= 0) return taken

    this.events.failed(
      Object.assign(new Error('Channel is closed'), { code: 'EPIPE' }),
    )
    return -1
  }

  /**
   * Hands a range to the socket and says how much it took, or -1 if it failed
   * @param bytes the array
   * @param offset where to start
   * @param length how many bytes
   */
  protected attempt(bytes: Uint8Array, offset: number, length: number): number {
    let taken: number
    try {
      const rangeTransport = this.rangeTransport
      if (rangeTransport !== null) {
        taken = rangeTransport.writeRange(bytes, offset, length)
      } else {
        const slice =
          offset === 0 && length === bytes.length
            ? bytes
            : bytes.subarray(offset, offset + length)
        taken = this.transport.write(slice)
      }
    } catch (cause) {
      this.events.failed(new Error('Write was refused', { cause }))
      return -1
    }

    if (taken >= 0) return taken

    this.events.failed(
      Object.assign(new Error('Channel is closed'), { code: 'EPIPE' }),
    )
    return -1
  }

  /**
   * Drops the pieces the socket took and trims the one it took part of
   * @param taken bytes the socket took
   */
  protected consume(taken: number): void {
    const entryBytes = this.entryBytes
    const entryArenas = this.entryArenas
    const entryHolds = this.entryHolds
    const mask = this.mask
    let remaining = taken

    while (this.count > 0) {
      const slot = this.head
      const bytes = entryBytes[slot]
      if (bytes === undefined) break
      if (remaining < bytes.length) {
        if (remaining > 0) entryBytes[slot] = bytes.subarray(remaining)
        break
      }

      remaining -= bytes.length
      if (entryHolds[slot] === 'lent') this.lending -= 1
      entryArenas[slot]?.release()
      entryBytes[slot] = OutboundQueue.unstaged
      entryArenas[slot] = null
      entryHolds[slot] = 'plain'
      this.head = (slot + 1) & mask
      this.count -= 1
    }

    if (this.count === 0) this.head = 0

    this.advance(taken)
  }

  /**
   * Appends one queued piece into the parallel ring arrays
   * @param bytes slice waiting for the socket
   * @param arena slab holding the slice, or null
   * @param hold who else can touch the slice
   */
  protected enqueue(
    bytes: Uint8Array,
    arena: StagingArena | null,
    hold: PieceHold,
  ): void {
    if (this.count === this.entryBytes.length) this.growEntries()

    const slot = (this.head + this.count) & this.mask
    this.entryBytes[slot] = bytes
    this.entryArenas[slot] = arena
    this.entryHolds[slot] = hold
    this.count += 1
  }

  /**
   * Doubles the entry ring arrays and lays waiting pieces out from slot zero
   */
  private growEntries(): void {
    const oldBytes = this.entryBytes
    const oldArenas = this.entryArenas
    const oldHolds = this.entryHolds
    const oldLength = oldBytes.length
    const nextLength =
      oldLength === 0 ? OutboundQueue.initialCapacity : oldLength * 2
    const nextBytes = new Array<Uint8Array>(nextLength).fill(
      OutboundQueue.unstaged,
    )
    const nextArenas = new Array<StagingArena | null>(nextLength).fill(null)
    const nextHolds = new Array<PieceHold>(nextLength).fill('plain')
    const head = this.head
    const tail = oldLength - head

    for (let index = 0; index < tail; index++) {
      nextBytes[index] = oldBytes[head + index] ?? OutboundQueue.unstaged
      nextArenas[index] = oldArenas[head + index] ?? null
      nextHolds[index] = oldHolds[head + index] ?? 'plain'
    }

    for (let index = 0; index < head; index++) {
      nextBytes[tail + index] = oldBytes[index] ?? OutboundQueue.unstaged
      nextArenas[tail + index] = oldArenas[index] ?? null
      nextHolds[tail + index] = oldHolds[index] ?? 'plain'
    }

    this.entryBytes = nextBytes
    this.entryArenas = nextArenas
    this.entryHolds = nextHolds
    this.head = 0
    this.mask = nextLength - 1
  }

  /**
   * Counts bytes the socket took and settles anyone waiting on them
   * @param taken bytes the socket took
   */
  protected advance(taken: number): void {
    this.written += taken
    this.resize(-taken)

    if (this.waiters.length > 0) {
      FlushWaiters.shared.settle(this.waiters, this.written)
    }
  }

  /**
   * Copies borrowed bytes still waiting so their owner can reuse them
   */
  private keep(): void {
    this.lend()
    if (this.lending === 0) return

    const mask = this.mask
    let slot = this.head
    for (let seen = 0; seen < this.count; seen++) {
      const bytes = this.entryBytes[slot]
      if (this.entryHolds[slot] === 'lent' && bytes !== undefined) {
        this.entryBytes[slot] = RuntimeBytesHelper.copyOf(bytes)
        this.entryHolds[slot] = 'shared'
      }

      slot = (slot + 1) & mask
    }

    this.lending = 0
  }

  /**
   * Moves any open borrowed runs into the queue
   */
  protected lend(): void {
    const prefix = this.prefixBytes
    if (prefix !== null) {
      this.enqueue(
        prefix.subarray(this.prefixFrom, this.prefixTo),
        null,
        'lent',
      )
      this.lending += 1
      this.dropPrefix()
    }

    const bytes = this.borrowedBytes
    if (bytes === null) return

    this.enqueue(
      bytes.subarray(this.borrowedFrom, this.borrowedTo),
      null,
      'lent',
    )
    this.lending += 1
    this.dropBorrowed()
  }

  /**
   * Notes the socket refusing bytes
   */
  protected block(): void {
    this.blocked = true
    this.seal()
  }

  /**
   * Moves the open staged or borrowed run into the queue
   */
  protected seal(): void {
    const shared = this.sharedBytes
    if (shared !== null) {
      this.enqueue(shared, null, 'shared')
      this.sharedBytes = null
    }

    this.lend()

    if (this.stagedTo > this.stagedFrom) {
      this.enqueue(
        this.staging.subarray(this.stagedFrom, this.stagedTo),
        this.arena,
        this.arena === null ? 'shared' : 'plain',
      )
      this.arena = null
      this.staging = OutboundQueue.unstaged
      this.stagedFrom = 0
      this.stagedTo = 0
      return
    }

    if (this.arena !== null) this.close()
  }

  /**
   * Lets go of the open run once nothing in it is waiting
   */
  protected close(): void {
    const arena = this.arena
    this.arena = null
    this.staging = OutboundQueue.unstaged
    this.stagedFrom = 0
    this.stagedTo = 0
    arena?.release()
  }

  /**
   * Changes the waiting total and tells anyone who cares about the water marks
   * @param delta bytes added or taken away
   */
  protected resize(delta: number): void {
    this.size += delta

    if (this.writable && this.size > this.limits.highWaterMark) {
      this.writable = false
      this.events.writability(false)
    } else if (!this.writable && this.size < this.limits.lowWaterMark) {
      this.writable = true
      this.events.writability(true)
    }
  }

  /**
   * Forgets the first of two borrowed runs
   */
  protected dropPrefix(): void {
    this.prefixBytes = null
    this.prefixFrom = 0
    this.prefixTo = 0
  }

  /**
   * Forgets the borrowed run
   */
  protected dropBorrowed(): void {
    this.borrowedBytes = null
    this.borrowedFrom = 0
    this.borrowedTo = 0
  }

  /**
   * Gives reserved bytes back to the slab
   * @param unused bytes at the end that weren't needed
   */
  protected abstract rewind(unused: number): void

  /**
   * Hands the queue's leading pieces to the socket and says whether to go on
   * @param head first piece waiting
   */
  protected abstract offer(head: Uint8Array): boolean

  /**
   * Hands part of the staging slab to the socket and says how much it took, or -1
   * @param from where the run starts
   * @param length how many bytes
   */
  protected abstract offerStaged(from: number, length: number): number

  /**
   * Sends two borrowed runs as one write where they fit
   * @param prefix array the first run points into
   * @param borrowed array the second run points into
   */
  protected abstract pushPair(prefix: Uint8Array, borrowed: Uint8Array): void
}
