import { ByteBuf } from '../../../buffer/bytes/index.ts'
import { type Flushable, FlushScheduler } from '../../flush/index.ts'
import type { Transport } from '../../transport/contract/index.ts'
import { StagingArena } from '../arena/index.ts'
import type { Outbound } from '../contract/index.ts'
import { QueueFullError } from '../error/index.ts'
import type { OutboundEvents } from '../events/index.ts'
import type { OutboundFactory } from '../factory/index.ts'
import type { OutboundLimits } from '../limits/index.ts'
import { type Tidy, Upkeep } from '../upkeep/index.ts'
import type { FlushWaiter } from '../waiter/index.ts'
import { FlushWaiters } from '../waiters/index.ts'

/**
 * Transport guaranteed to expose writeRange
 */
type RangeTransport = Transport & {
  /**
   * Sends part of an array without making a view of it
   * @param bytes the array
   * @param offset where to start
   * @param length how many bytes
   */
  writeRange(bytes: Uint8Array, offset: number, length: number): number
}

/**
 * Transport guaranteed to expose writeOwned
 */
type OwnedTransport = Transport & {
  /**
   * Sends owned immutable bytes directly without copying
   * @param bytes immutable array to send
   */
  writeOwned(bytes: Uint8Array): number
}

/**
 * Transport guaranteed to expose cork and uncork
 */
type CorkTransport = Transport & {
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
 * Outgoing bytes of a stream socket, sent in as few writes as it can
 * @class
 */
export class StreamOutbound implements Outbound, Flushable, Tidy {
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
   * Most bytes gathered into one write
   */
  private static readonly gatherLimit = 256 * 1024

  /**
   * Least a slow socket is offered
   */
  private static readonly gatherFloor = 16 * 1024

  /**
   * Ring storage every outbound starts on
   */
  private static readonly noBytes: Uint8Array[] = []

  /**
   * Arena column every outbound starts on
   */
  private static readonly noArenas: (StagingArena | null)[] = []

  /**
   * Lent column every outbound starts on
   */
  private static readonly noLent: boolean[] = []

  /**
   * Shared room for gathering queued pieces
   */
  private static readonly scratch: Uint8Array = new Uint8Array(
    StreamOutbound.gatherLimit,
  )

  /**
   * Staging before any write
   */
  private static readonly unstaged: Uint8Array = new Uint8Array(0)

  /**
   * Size of each non-rewinding slab for asynchronous transports
   */
  private static readonly bumpSlabSize = 32 * 1024

  /**
   * Active non-rewinding slab for asynchronous transports
   */
  private static bumpSlab: Uint8Array = StreamOutbound.unstaged

  /**
   * Next free byte in the active bump slab
   */
  private static bumpUsed = 0

  /**
   * Socket the bytes go to
   */
  private readonly transport: Transport

  /**
   * Whether the transport retains written buffers asynchronously
   */
  private readonly asyncWrite: boolean

  /**
   * Transport cast to RangeTransport if writeRange is present, or null
   */
  private readonly rangeTransport: RangeTransport | null

  /**
   * Transport cast to OwnedTransport if writeOwned is present, or null
   */
  private readonly ownedTransport: OwnedTransport | null

  /**
   * Transport cast to CorkTransport if cork and uncork are present, or null
   */
  private readonly corkTransport: CorkTransport | null

  /**
   * Water marks, cap and delay
   */
  private readonly limits: OutboundLimits

  /**
   * Maximum queued bytes eligible for direct borrowed writes
   */
  private readonly directBorrowLimit: number

  /**
   * Who hears about writability and failures
   */
  private readonly events: OutboundEvents

  /**
   * Byte slices waiting in the ring
   */
  private entryBytes: Uint8Array[]

  /**
   * Staging slabs lined up with entryBytes
   */
  private entryArenas: (StagingArena | null)[]

  /**
   * Whether each queued piece is lent for the read
   */
  private entryLent: boolean[]

  /**
   * Ring index of the oldest waiting piece
   */
  private head: number

  /**
   * Pieces currently waiting in the ring
   */
  private count: number

  /**
   * Bitmask for wrapping ring indices
   */
  private mask: number

  /**
   * People waiting on flushed()
   */
  private readonly waiters: FlushWaiter[]

  /**
   * Slab holding the open staged run
   */
  private staging: Uint8Array

  /**
   * Slab the open run lives in, or null
   */
  private arena: StagingArena | null

  /**
   * Slab of its own once its writes stop lining up with other channels, or null
   */
  private own: StagingArena | null

  /**
   * Where the open staged run starts
   */
  private stagedFrom: number

  /**
   * Where the open staged run ends
   */
  private stagedTo: number

  /**
   * Sole pending shared frame waiting without a ring entry, or null
   */
  private sharedBytes: Uint8Array | null

  /**
   * Leading borrowed array preceding borrowedBytes, or null
   */
  private prefixBytes: Uint8Array | null

  /**
   * Where the leading borrowed run starts
   */
  private prefixFrom: number

  /**
   * Where the leading borrowed run ends
   */
  private prefixTo: number

  /**
   * Array the open borrowed run points into, or null
   */
  private borrowedBytes: Uint8Array | null

  /**
   * Where the open borrowed run starts
   */
  private borrowedFrom: number

  /**
   * Where the open borrowed run ends
   */
  private borrowedTo: number

  /**
   * Queued entries still lent from the current read
   */
  private lending: number

  /**
   * Bytes waiting in total
   */
  private size: number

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
  private blocked: boolean

  /**
   * Upkeep visits since the socket last refused bytes
   */
  private blockedFor: number

  /**
   * Whether a long block moved its bytes out of shared slabs
   */
  private stalled: boolean

  /**
   * Whether it staged anything since the last upkeep visit
   */
  private recent: boolean

  /**
   * Whether upkeep is visiting it
   */
  private watched: boolean

  /**
   * Error it stopped with, or null
   */
  private failure: Error | null

  /**
   * Bytes the socket is likely to take in one go
   */
  private appetite: number

  /**
   * @param transport socket the bytes go to
   * @param limits water marks, cap and delay
   * @param events who hears about writability and failures
   */
  public constructor(
    transport: Transport,
    limits: OutboundLimits,
    events: OutboundEvents,
  ) {
    this.transport = transport
    this.asyncWrite = transport.asyncWrite === true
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
    this.entryBytes = StreamOutbound.noBytes
    this.entryArenas = StreamOutbound.noArenas
    this.entryLent = StreamOutbound.noLent
    this.head = 0
    this.count = 0
    this.mask = 0
    this.waiters = []
    this.staging = StreamOutbound.unstaged
    this.arena = null
    this.own = null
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
    this.blockedFor = 0
    this.stalled = false
    this.recent = false
    this.watched = false
    this.failure = null
    this.appetite = StreamOutbound.gatherLimit
  }

  /**
   * Builds one for a channel
   * @param transport socket the bytes go to
   * @param limits water marks, cap and delay
   * @param events who hears about writability and failures
   */
  public static readonly of: OutboundFactory = (
    transport: Transport,
    limits: OutboundLimits,
    events: OutboundEvents,
  ): StreamOutbound => new StreamOutbound(transport, limits, events)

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
    this.enqueue(bytes, null, false)
    this.resize(length)
  }

  /**
   * Makes room in the staging slab and says where it starts, or -1
   * @param size bytes wanted
   */
  public reserve(size: number): number {
    if (
      this.failure !== null ||
      size <= 0 ||
      size > StreamOutbound.stagingLimit
    ) {
      return -1
    }

    if (this.size + size > this.limits.maxPendingBytes) return -1
    if (this.asyncWrite) return this.reserveBump(size)

    let arena = this.arena
    if (arena?.top !== this.stagedTo || arena.top + size > arena.bytes.length) {
      arena = this.open(size)
    }

    const offset = this.stagedTo
    this.stagedTo += size
    arena.top = this.stagedTo
    this.size += size
    return offset
  }

  /**
   * Queues what was written into reserved room
   * @param unused bytes of the room left over
   */
  public commit(unused = 0): void {
    if (unused > 0) {
      const back = Math.min(unused, this.stagedTo - this.stagedFrom)
      if (this.asyncWrite) {
        if (
          this.staging === StreamOutbound.bumpSlab &&
          StreamOutbound.bumpUsed === this.stagedTo
        ) {
          StreamOutbound.bumpUsed -= back
        }
      } else {
        const arena = this.arena
        if (arena !== null && arena.top === this.stagedTo) arena.top -= back
      }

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
    Upkeep.shared.forget(this)
    this.close()

    const mask = this.mask
    let slot = this.head
    for (let seen = 0; seen < this.count; seen++) {
      this.entryArenas[slot]?.release()
      slot = (slot + 1) & mask
    }

    this.entryBytes = StreamOutbound.noBytes
    this.entryArenas = StreamOutbound.noArenas
    this.entryLent = StreamOutbound.noLent
    this.head = 0
    this.count = 0
    this.mask = 0
    this.sharedBytes = null
    this.prefixBytes = null
    this.prefixFrom = 0
    this.prefixTo = 0
    this.borrowedBytes = null
    this.borrowedFrom = 0
    this.borrowedTo = 0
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
      length <= StreamOutbound.stagingLimit ? this.reserve(length) : -1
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
    this.enqueue(borrowed ? view.slice() : view, null, false)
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
  private push(): void {
    if (this.count === 0) {
      if (this.prefixBytes !== null && this.borrowedBytes !== null) {
        this.pushBorrowedPair(this.prefixBytes, this.borrowedBytes)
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
    const ownedTransport = this.ownedTransport
    const asyncWrite = this.asyncWrite

    while (this.count > 0 && this.failure === null) {
      const headBytes = this.entryBytes[this.head]
      if (headBytes === undefined) return

      let attempted: number
      let taken: number
      if (asyncWrite && ownedTransport !== null) {
        const gathered = this.gatherBump()
        if (gathered !== null) {
          attempted = gathered.length
          taken = this.attemptOwned(ownedTransport, gathered)
        } else {
          attempted = headBytes.length
          if (this.entryLent[this.head] !== true) {
            taken = this.attemptOwned(ownedTransport, headBytes)
          } else if (attempted <= StreamOutbound.bumpSlabSize) {
            const copy = StreamOutbound.allocateBump(attempted)
            if (attempted >= 24) {
              copy.set(headBytes, 0)
            } else {
              ByteBuf.copyBytes(headBytes, 0, copy, 0, attempted)
            }

            taken = this.attemptOwned(ownedTransport, copy)
          } else {
            taken = this.attempt(headBytes, 0, attempted)
          }
        }
      } else {
        const gathered = this.gather()
        attempted = gathered > 0 ? gathered : headBytes.length
        taken =
          gathered > 0
            ? this.attempt(StreamOutbound.scratch, 0, gathered)
            : ownedTransport !== null &&
                this.entryArenas[this.head] === null &&
                this.entryLent[this.head] !== true
              ? this.attemptOwned(ownedTransport, headBytes)
              : this.attempt(headBytes, 0, attempted)
      }

      if (taken < 0) return

      this.consume(taken)
      if (taken < attempted) {
        this.appetite = Math.min(
          StreamOutbound.gatherLimit,
          Math.max(StreamOutbound.gatherFloor, taken * 2),
        )
        this.block()
        return
      }

      if (this.appetite < StreamOutbound.gatherLimit) this.appetite *= 2
    }
  }

  /**
   * Writes a single shared frame straight to the socket
   * @param bytes immutable shared payload
   */
  private pushShared(bytes: Uint8Array): void {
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

    this.enqueue(taken === 0 ? bytes : bytes.subarray(taken), null, false)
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

    const ownedTransport = this.ownedTransport
    const taken =
      this.asyncWrite && ownedTransport !== null
        ? this.attemptOwned(
            ownedTransport,
            this.staging.subarray(from, this.stagedTo),
          )
        : this.attempt(this.staging, from, length)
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
  private pushBorrowed(bytes: Uint8Array): void {
    const from = this.borrowedFrom
    const length = this.borrowedTo - from
    const taken = this.attempt(bytes, from, length)
    if (taken < 0) return

    if (taken === length) {
      this.borrowedBytes = null
      this.borrowedFrom = 0
      this.borrowedTo = 0
      this.advance(taken)
      return
    }

    this.borrowedFrom = from + taken
    this.advance(taken)
    this.block()
  }

  /**
   * Gathers a two-piece borrowed pair straight into scratch for one write
   * @param prefix leading borrowed array
   * @param borrowed trailing borrowed array
   */
  private pushBorrowedPair(prefix: Uint8Array, borrowed: Uint8Array): void {
    const prefixFrom = this.prefixFrom
    const prefixLength = this.prefixTo - prefixFrom
    const borrowedFrom = this.borrowedFrom
    const borrowedLength = this.borrowedTo - borrowedFrom
    const total = prefixLength + borrowedLength
    const ownedTransport = this.ownedTransport

    if (
      this.asyncWrite &&
      ownedTransport !== null &&
      total <= StreamOutbound.bumpSlabSize
    ) {
      const slice = StreamOutbound.allocateBump(total)
      ByteBuf.copyBytes(prefix, prefixFrom, slice, 0, prefixLength)
      ByteBuf.copyBytes(
        borrowed,
        borrowedFrom,
        slice,
        prefixLength,
        borrowedLength,
      )
      const taken = this.attemptOwned(ownedTransport, slice)
      if (taken < 0) return

      this.prefixBytes = null
      this.prefixFrom = 0
      this.prefixTo = 0
      this.borrowedBytes = null
      this.borrowedFrom = 0
      this.borrowedTo = 0
      if (taken === total) {
        this.advance(taken)
        return
      }

      this.enqueue(taken === 0 ? slice : slice.subarray(taken), null, false)
      this.advance(taken)
      this.block()
      return
    }

    if (total <= StreamOutbound.gatherLimit) {
      const scratch = StreamOutbound.scratch
      ByteBuf.copyBytes(prefix, prefixFrom, scratch, 0, prefixLength)
      ByteBuf.copyBytes(
        borrowed,
        borrowedFrom,
        scratch,
        prefixLength,
        borrowedLength,
      )
      const taken = this.attempt(scratch, 0, total)
      if (taken < 0) return

      if (taken === total) {
        this.prefixBytes = null
        this.prefixFrom = 0
        this.prefixTo = 0
        this.borrowedBytes = null
        this.borrowedFrom = 0
        this.borrowedTo = 0
        this.advance(taken)
        return
      }

      if (taken < prefixLength) {
        this.prefixFrom = prefixFrom + taken
      } else {
        this.prefixBytes = null
        this.prefixFrom = 0
        this.prefixTo = 0
        this.borrowedFrom = borrowedFrom + (taken - prefixLength)
      }

      this.advance(taken)
      this.block()
      return
    }

    const taken = this.attempt(prefix, prefixFrom, prefixLength)
    if (taken < 0) return

    if (taken < prefixLength) {
      this.prefixFrom = prefixFrom + taken
      this.advance(taken)
      this.block()
      return
    }

    this.prefixBytes = null
    this.prefixFrom = 0
    this.prefixTo = 0
    this.advance(taken)
    if (this.failure !== null) return

    if (this.count === 0 && this.borrowedBytes === borrowed) {
      this.pushBorrowed(borrowed)
    } else if (this.size > 0) {
      this.push()
    }
  }

  /**
   * Hands owned immutable bytes to the socket and says how much it took, or -1
   * @param transport socket supporting zero-copy owned writes
   * @param bytes immutable array to send
   */
  private attemptOwned(transport: OwnedTransport, bytes: Uint8Array): number {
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
  private attempt(bytes: Uint8Array, offset: number, length: number): number {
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
   * Copies leading pieces into the scratch array and says how many bytes, or 0 for one piece
   */
  private gather(): number {
    if (this.count < 2) return 0

    const entryBytes = this.entryBytes
    const mask = this.mask
    const head = this.head
    const first = entryBytes[head]
    const second = entryBytes[(head + 1) & mask]
    if (first === undefined || second === undefined) return 0

    const limit = Math.min(StreamOutbound.gatherLimit, this.appetite)
    if (first.length + second.length > limit) return 0

    let size = 0
    let slot = head
    for (let seen = 0; seen < this.count; seen++) {
      const bytes = entryBytes[slot]
      if (bytes === undefined || size + bytes.length > limit) break

      StreamOutbound.scratch.set(bytes, size)
      size += bytes.length
      slot = (slot + 1) & mask
    }

    return size
  }

  /**
   * Gathers leading pieces into a non-rewinding bump slice, or null
   */
  private gatherBump(): Uint8Array | null {
    if (this.count < 2) return null

    const entryBytes = this.entryBytes
    const mask = this.mask
    const head = this.head
    const first = entryBytes[head]
    const second = entryBytes[(head + 1) & mask]
    if (first === undefined || second === undefined) return null

    const limit = StreamOutbound.bumpSlabSize
    const pair = first.length + second.length
    if (pair > limit) return null

    let total = pair
    let count = 2
    let slot = (head + 2) & mask
    while (count < this.count) {
      const bytes = entryBytes[slot]
      if (bytes === undefined || total + bytes.length > limit) break

      total += bytes.length
      count += 1
      slot = (slot + 1) & mask
    }

    const slice = StreamOutbound.allocateBump(total)
    let offset = 0
    slot = head
    for (let seen = 0; seen < count; seen++) {
      const bytes = entryBytes[slot]
      if (bytes === undefined) break

      if (bytes.length >= 24) {
        slice.set(bytes, offset)
      } else {
        ByteBuf.copyBytes(bytes, 0, slice, offset, bytes.length)
      }

      offset += bytes.length
      slot = (slot + 1) & mask
    }

    return slice
  }

  /**
   * Reserves room in the shared non-rewinding bump slab
   * @param size bytes wanted
   */
  private reserveBump(size: number): number {
    let slab = this.staging
    const hasOpen = this.stagedTo > this.stagedFrom
    if (
      !hasOpen ||
      slab !== StreamOutbound.bumpSlab ||
      StreamOutbound.bumpUsed !== this.stagedTo ||
      this.stagedTo + size > slab.length
    ) {
      this.seal()
      if (StreamOutbound.bumpUsed + size > StreamOutbound.bumpSlab.length) {
        StreamOutbound.bumpSlab = Buffer.allocUnsafe(
          StreamOutbound.bumpSlabSize,
        )
        StreamOutbound.bumpUsed = 0
      }

      slab = StreamOutbound.bumpSlab
      this.staging = slab
      this.stagedFrom = StreamOutbound.bumpUsed
      this.stagedTo = StreamOutbound.bumpUsed
    }

    const offset = this.stagedTo
    this.stagedTo = offset + size
    StreamOutbound.bumpUsed = this.stagedTo
    this.size += size
    return offset
  }

  /**
   * Allocates an immutable slice from the non-rewinding bump slab
   * @param length bytes wanted
   */
  private static allocateBump(length: number): Uint8Array {
    if (StreamOutbound.bumpUsed + length > StreamOutbound.bumpSlab.length) {
      StreamOutbound.bumpSlab = Buffer.allocUnsafe(StreamOutbound.bumpSlabSize)
      StreamOutbound.bumpUsed = 0
    }

    const start = StreamOutbound.bumpUsed
    const end = start + length
    StreamOutbound.bumpUsed = end
    return StreamOutbound.bumpSlab.subarray(start, end)
  }

  /**
   * Drops the pieces the socket took and trims the one it took part of
   * @param taken bytes the socket took
   */
  private consume(taken: number): void {
    const entryBytes = this.entryBytes
    const entryArenas = this.entryArenas
    const entryLent = this.entryLent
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
      if (entryLent[slot] === true) this.lending -= 1
      entryArenas[slot]?.release()
      entryBytes[slot] = StreamOutbound.unstaged
      entryArenas[slot] = null
      entryLent[slot] = false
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
   * @param lent whether the slice belongs to the running read
   */
  private enqueue(
    bytes: Uint8Array,
    arena: StagingArena | null,
    lent: boolean,
  ): void {
    if (this.count === this.entryBytes.length) this.growEntries()

    const slot = (this.head + this.count) & this.mask
    this.entryBytes[slot] = bytes
    this.entryArenas[slot] = arena
    this.entryLent[slot] = lent
    this.count += 1
  }

  /**
   * Doubles the entry ring arrays and lays waiting pieces out from slot zero
   */
  private growEntries(): void {
    const oldBytes = this.entryBytes
    const oldArenas = this.entryArenas
    const oldLent = this.entryLent
    const oldLength = oldBytes.length
    const nextLength =
      oldLength === 0 ? StreamOutbound.initialCapacity : oldLength * 2
    const nextBytes = new Array<Uint8Array>(nextLength).fill(
      StreamOutbound.unstaged,
    )
    const nextArenas = new Array<StagingArena | null>(nextLength).fill(null)
    const nextLent = new Array<boolean>(nextLength).fill(false)
    const head = this.head
    const tail = oldLength - head

    for (let index = 0; index < tail; index++) {
      nextBytes[index] = oldBytes[head + index] ?? StreamOutbound.unstaged
      nextArenas[index] = oldArenas[head + index] ?? null
      nextLent[index] = oldLent[head + index] ?? false
    }

    for (let index = 0; index < head; index++) {
      nextBytes[tail + index] = oldBytes[index] ?? StreamOutbound.unstaged
      nextArenas[tail + index] = oldArenas[index] ?? null
      nextLent[tail + index] = oldLent[index] ?? false
    }

    this.entryBytes = nextBytes
    this.entryArenas = nextArenas
    this.entryLent = nextLent
    this.head = 0
    this.mask = nextLength - 1
  }

  /**
   * Counts bytes the socket took and settles anyone waiting on them
   * @param taken bytes the socket took
   */
  private advance(taken: number): void {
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
      if (this.entryLent[slot] === true && bytes !== undefined) {
        this.entryBytes[slot] = bytes.slice()
        this.entryLent[slot] = false
      }

      slot = (slot + 1) & mask
    }

    this.lending = 0
  }

  /**
   * Moves any open borrowed runs into the queue
   */
  private lend(): void {
    const prefix = this.prefixBytes
    if (prefix !== null) {
      this.enqueue(prefix.subarray(this.prefixFrom, this.prefixTo), null, true)
      this.lending += 1
      this.prefixBytes = null
      this.prefixFrom = 0
      this.prefixTo = 0
    }

    const bytes = this.borrowedBytes
    if (bytes === null) return

    this.enqueue(bytes.subarray(this.borrowedFrom, this.borrowedTo), null, true)
    this.lending += 1
    this.borrowedBytes = null
    this.borrowedFrom = 0
    this.borrowedTo = 0
  }

  /**
   * Visits from upkeep, moving a stuck socket's bytes out of shared slabs and dropping an idle slab
   */
  public tidy(): boolean {
    if (this.failure !== null) {
      this.watched = false
      return false
    }

    if (this.blocked) {
      this.blockedFor += 1
      if (this.blockedFor > 1 && !this.stalled) this.unpin()
      return true
    }

    if (this.recent || this.size > 0) {
      this.recent = false
      return true
    }

    if (this.arena === null) this.own = null
    this.stalled = false
    this.watched = false
    return false
  }

  /**
   * Notes the socket refusing bytes and asks upkeep to keep an eye on it
   */
  private block(): void {
    this.blocked = true
    this.blockedFor = 0
    this.seal()
    if (!this.asyncWrite) this.watch()
  }

  /**
   * Puts it on upkeep's round
   */
  private watch(): void {
    if (this.watched) return

    this.watched = true
    Upkeep.shared.watch(this)
  }

  /**
   * Copies queued bytes out of shared slabs and stages in its own from now on
   */
  private unpin(): void {
    this.stalled = true
    this.seal()

    const mask = this.mask
    let slot = this.head
    for (let seen = 0; seen < this.count; seen++) {
      const bytes = this.entryBytes[slot]
      const arena = this.entryArenas[slot] ?? null
      if (bytes !== undefined && arena?.isShared === true) {
        this.entryBytes[slot] = bytes.slice()
        this.entryArenas[slot] = null
        arena.release()
      }

      slot = (slot + 1) & mask
    }
  }

  /**
   * Moves the open staged or borrowed run into the queue
   */
  private seal(): void {
    const shared = this.sharedBytes
    if (shared !== null) {
      this.enqueue(shared, null, false)
      this.sharedBytes = null
    }

    this.lend()

    const arena = this.arena
    if (arena !== null) {
      if (this.stagedTo === this.stagedFrom) {
        this.close()
        return
      }

      this.enqueue(
        this.staging.subarray(this.stagedFrom, this.stagedTo),
        arena,
        false,
      )
      this.arena = null
      this.staging = StreamOutbound.unstaged
      this.stagedFrom = 0
      this.stagedTo = 0
      return
    }

    if (this.stagedTo > this.stagedFrom) {
      this.enqueue(
        this.staging.subarray(this.stagedFrom, this.stagedTo),
        null,
        false,
      )
      this.staging = StreamOutbound.unstaged
      this.stagedFrom = 0
      this.stagedTo = 0
    }
  }

  /**
   * Closes the current run and starts a new one in a slab
   * @param size bytes the new run needs first
   */
  private open(size: number): StagingArena {
    const previous = this.arena
    const interleaved =
      previous !== null &&
      previous.top !== this.stagedTo &&
      this.stagedTo !== this.stagedFrom
    const alone = this.limits.flushDelay > 0 || interleaved || this.stalled
    this.recent = true
    if (this.own === null && alone) {
      this.own = StagingArena.solo(StreamOutbound.stagingLimit)
      this.watch()
    }

    this.seal()
    const arena =
      this.own === null
        ? StagingArena.claim(size, StreamOutbound.stagingSize)
        : this.room(this.own, size)
    this.arena = arena
    this.staging = arena.bytes
    this.stagedFrom = arena.top
    this.stagedTo = arena.top
    return arena
  }

  /**
   * Held room in this channel's own slab, grown if it's full
   * @param own the slab it has now
   * @param size bytes the run needs first
   */
  private room(own: StagingArena, size: number): StagingArena {
    if (own.fits(size)) {
      own.hold()
      return own
    }

    const grown = StagingArena.solo(
      Math.min(own.bytes.length * 2, StreamOutbound.stagingSize),
    )
    this.own = grown
    grown.hold()
    this.watch()
    return grown
  }

  /**
   * Lets go of the open run once nothing in it is waiting
   */
  private close(): void {
    const arena = this.arena
    this.arena = null
    this.staging = StreamOutbound.unstaged
    this.stagedFrom = 0
    this.stagedTo = 0
    arena?.release()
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
