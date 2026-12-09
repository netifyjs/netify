import { ByteBuf } from '../../buffer/index.ts'
import { type Flushable, FlushScheduler } from '../flush/index.ts'
import type { Transport } from '../transport/index.ts'
import { StagingArena } from './arena/index.ts'
import { QueueFullError } from './error/index.ts'
import { type Tidy, Upkeep } from './upkeep/index.ts'

/**
 * Who hears about a buffer's state changing
 */
export type OutboundEvents = {
  /**
   * The buffer crossed a water mark
   * @param writable which way it went
   */
  writability(writable: boolean): void

  /**
   * A write was refused or the socket failed
   * @param error what went wrong
   */
  failed(error: Error): void
}

/**
 * How much a channel may hold before it pushes back
 */
export type OutboundLimits = {
  /**
   * Waiting bytes that make the channel unwritable
   */
  readonly highWaterMark: number

  /**
   * Waiting bytes that make it writable again
   */
  readonly lowWaterMark: number

  /**
   * Waiting bytes past which writes are refused
   */
  readonly maxPendingBytes: number

  /**
   * Milliseconds a flush waits for more writes, or zero
   */
  readonly flushDelay: number
}

/**
 * Where a channel's outgoing bytes wait for the socket
 */
export type Outbound = {
  /**
   * Whether it's below the high water mark
   */
  readonly isWritable: boolean

  /**
   * Bytes waiting to go out
   */
  readonly pendingBytes: number

  /**
   * Bytes the socket has taken so far
   */
  readonly writtenBytes: number

  /**
   * Array that reserved room points into
   */
  readonly stagingBuffer: Uint8Array

  /**
   * Queues a message the head of the pipeline was given, or throws for one it can't send
   * @param message bytes, a buffer or something the transport knows
   */
  write(message: unknown): void

  /**
   * Queues a borrowed byte range directly from an active read buffer
   * @param source array the bytes live in
   * @param start where they begin
   * @param length how many there are
   */
  writeBorrowedRange?(source: Uint8Array, start: number, length: number): void

  /**
   * Makes room to write into directly and says where it starts, or -1
   * @param size bytes wanted
   */
  reserve(size: number): number

  /**
   * Queues what was written into reserved room
   * @param unused bytes of the room left over
   */
  commit(unused?: number): void

  /**
   * Asks for everything queued to go out
   */
  flush(): void

  /**
   * Sends right away what a flush asked for
   */
  send(): void

  /**
   * Carries on after the socket emptied
   */
  drain(): void

  /**
   * Settles once everything queued so far is out
   */
  flushed(): Promise<void>

  /**
   * Notes the channel's own read starting or ending
   * @param reading whether it's inside a read
   */
  reading(reading: boolean): void

  /**
   * Drops everything waiting and refuses later writes
   * @param error why it stopped
   */
  fail(error: Error): void
}

/**
 * Builds the outbound side for a channel's transport
 */
export type OutboundFactory = (
  transport: Transport,
  limits: OutboundLimits,
  events: OutboundEvents,
) => Outbound

/**
 * Wraps a channel's outbound side in another one
 */
export type OutboundDecorator<T extends Outbound = Outbound> = (
  inner: Outbound,
  limits: OutboundLimits,
  events: OutboundEvents,
) => T

/**
 * Bytes queued for the socket
 */
type Entry = {
  /**
   * What's left to send
   */
  bytes: Uint8Array

  /**
   * Staging slab the bytes sit in, or null
   */
  arena: StagingArena | null

  /**
   * Whether the bytes belong to the read that's running
   */
  lent: boolean
}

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
   * Most bytes gathered into one write
   */
  private static readonly gatherLimit = 256 * 1024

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
   * Socket the bytes go to
   */
  private readonly transport: Transport

  /**
   * Water marks, cap and delay
   */
  private readonly limits: OutboundLimits

  /**
   * Who hears about writability and failures
   */
  private readonly events: OutboundEvents

  /**
   * Pieces waiting, from first onwards
   */
  private entries: Entry[]

  /**
   * Index of the oldest waiting piece
   */
  private first: number

  /**
   * People waiting on flushed()
   */
  private readonly waiters: Waiter[]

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
    this.limits = limits
    this.events = events
    this.entries = []
    this.first = 0
    this.waiters = []
    this.staging = StreamOutbound.unstaged
    this.arena = null
    this.own = null
    this.stagedFrom = 0
    this.stagedTo = 0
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
    this.add(source, start, length, true)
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
      const arena = this.arena
      if (arena !== null && arena.top === this.stagedTo) arena.top -= back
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
    if (this.borrowedBytes !== null || this.lending > 0) this.keep()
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
  }

  /**
   * Settles once everything queued so far is out
   */
  public flushed(): Promise<void> {
    if (this.failure !== null) return Promise.reject(this.failure)
    if (this.size === 0) return Promise.resolve()

    const target = this.written + this.size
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
    Upkeep.shared.forget(this)
    this.close()

    for (let index = this.first; index < this.entries.length; index++) {
      this.entries[index]?.arena?.release()
    }

    this.entries = []
    this.first = 0
    this.borrowedBytes = null
    this.lending = 0
    this.size = 0
    for (const waiter of this.waiters.splice(0)) waiter.result.reject(error)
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
    const view = source.subarray(start, start + length)
    this.entries.push({
      bytes: borrowed ? view.slice() : view,
      arena: null,
      lent: false,
    })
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
      this.seal()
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
    if (this.first === this.entries.length) {
      if (this.borrowedBytes === null) this.pushStaged()
      else this.pushBorrowed(this.borrowedBytes)
      return
    }

    this.seal()
    while (this.first < this.entries.length && this.failure === null) {
      const head = this.entries[this.first]
      if (head === undefined) return

      const gathered = this.gather()
      const attempted = gathered > 0 ? gathered : head.bytes.length
      const taken =
        gathered > 0
          ? this.attempt(StreamOutbound.scratch, 0, gathered)
          : this.attempt(head.bytes, 0, attempted)
      if (taken < 0) return

      this.consume(taken)
      if (taken < attempted) {
        this.block()
        return
      }
    }
  }

  /**
   * Writes the open staged run alone, straight from the slab
   */
  private pushStaged(): void {
    const from = this.stagedFrom
    const length = this.stagedTo - from
    if (length === 0) return

    const taken = this.attempt(this.staging, from, length)
    if (taken < 0) return

    this.stagedFrom = from + taken
    this.advance(taken)
    if (taken === length) {
      this.close()
      return
    }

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

    this.borrowedFrom = from + taken
    this.advance(taken)
    if (taken === length) {
      this.borrowedBytes = null
      return
    }

    this.block()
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
      const transport = this.transport
      taken =
        transport.writeRange === undefined
          ? transport.write(bytes.subarray(offset, offset + length))
          : transport.writeRange(bytes, offset, length)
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
    const entries = this.entries
    const head = entries[this.first]
    const next = entries[this.first + 1]
    if (head === undefined || next === undefined) return 0

    const limit = StreamOutbound.gatherLimit
    if (head.bytes.length + next.bytes.length > limit) return 0

    let size = 0
    for (let index = this.first; index < entries.length; index++) {
      const bytes = entries[index]?.bytes
      if (bytes === undefined || size + bytes.length > limit) break

      StreamOutbound.scratch.set(bytes, size)
      size += bytes.length
    }

    return size
  }

  /**
   * Drops the pieces the socket took and trims the one it took part of
   * @param taken bytes the socket took
   */
  private consume(taken: number): void {
    const entries = this.entries
    let remaining = taken

    while (this.first < entries.length) {
      const entry = entries[this.first]
      if (entry === undefined) break
      if (remaining < entry.bytes.length) {
        if (remaining > 0) entry.bytes = entry.bytes.subarray(remaining)
        break
      }

      remaining -= entry.bytes.length
      if (entry.lent) this.lending -= 1
      entry.arena?.release()
      this.first += 1
    }

    if (this.first === entries.length) {
      entries.length = 0
      this.first = 0
    } else if (this.first > 1024 && this.first * 2 > entries.length) {
      this.entries = entries.slice(this.first)
      this.first = 0
    }

    this.advance(taken)
  }

  /**
   * Counts bytes the socket took and settles anyone waiting on them
   * @param taken bytes the socket took
   */
  private advance(taken: number): void {
    this.written += taken
    this.resize(-taken)

    const waiters = this.waiters
    if (waiters.length === 0) return

    let settled = 0
    while (settled < waiters.length) {
      const waiter = waiters[settled]
      if (waiter === undefined || waiter.target > this.written) break

      waiter.result.resolve(undefined)
      settled += 1
    }

    if (settled > 0) waiters.splice(0, settled)
  }

  /**
   * Copies borrowed bytes still waiting so their owner can reuse them
   */
  private keep(): void {
    this.lend()
    if (this.lending === 0) return

    for (let index = this.first; index < this.entries.length; index++) {
      const entry = this.entries[index]
      if (entry?.lent !== true) continue

      entry.bytes = entry.bytes.slice()
      entry.lent = false
    }

    this.lending = 0
  }

  /**
   * Moves the open borrowed run into the queue
   */
  private lend(): void {
    const bytes = this.borrowedBytes
    if (bytes === null) return

    this.entries.push({
      bytes: bytes.subarray(this.borrowedFrom, this.borrowedTo),
      arena: null,
      lent: true,
    })
    this.lending += 1
    this.borrowedBytes = null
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
    this.watch()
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

    const entries = this.entries
    for (let index = this.first; index < entries.length; index++) {
      const entry = entries[index]
      const arena = entry?.arena ?? null
      if (entry === undefined || arena?.isShared !== true) continue

      entry.bytes = entry.bytes.slice()
      entry.arena = null
      arena.release()
    }
  }

  /**
   * Moves the open staged or borrowed run into the queue
   */
  private seal(): void {
    this.lend()

    const arena = this.arena
    if (arena === null) return
    if (this.stagedTo === this.stagedFrom) {
      this.close()
      return
    }

    this.entries.push({
      bytes: this.staging.subarray(this.stagedFrom, this.stagedTo),
      arena,
      lent: false,
    })
    this.arena = null
    this.staging = StreamOutbound.unstaged
    this.stagedFrom = 0
    this.stagedTo = 0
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
    if (arena === null) return

    this.arena = null
    this.staging = StreamOutbound.unstaged
    this.stagedFrom = 0
    this.stagedTo = 0
    arena.release()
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
