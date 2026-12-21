import { ByteBuf } from '../../../buffer/bytes/index.ts'
import type { Transport } from '../../transport/contract/index.ts'
import { StagingArena } from '../arena/index.ts'
import { AsyncOutbound } from '../async/index.ts'
import type { OutboundEvents } from '../events/index.ts'
import type { OutboundFactory } from '../factory/index.ts'
import type { OutboundLimits } from '../limits/index.ts'
import { OutboundQueue } from '../queue/index.ts'
import { type Tidy, Upkeep } from '../upkeep/index.ts'

/**
 * Sends to sockets that take bytes there and then, in as few writes as it can
 * @class
 */
export class StreamOutbound extends OutboundQueue implements Tidy {
  /**
   * Most bytes gathered into one write
   */
  private static readonly gatherLimit = 256 * 1024

  /**
   * Least a slow socket is offered
   */
  private static readonly gatherFloor = 16 * 1024

  /**
   * Shared room for gathering queued pieces
   */
  private static readonly scratch: Uint8Array = new Uint8Array(
    StreamOutbound.gatherLimit,
  )

  /**
   * Slab of its own once its writes stop lining up with other channels, or null
   */
  private own: StagingArena | null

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
    super(transport, limits, events)

    this.own = null
    this.blockedFor = 0
    this.stalled = false
    this.recent = false
    this.watched = false
    this.appetite = StreamOutbound.gatherLimit
  }

  /**
   * Picks the outbound that suits a channel's transport
   * @param transport socket the bytes go to
   * @param limits water marks, cap and delay
   * @param events who hears about writability and failures
   */
  public static readonly of: OutboundFactory = (
    transport: Transport,
    limits: OutboundLimits,
    events: OutboundEvents,
  ): OutboundQueue =>
    transport.asyncWrite === true && transport.writeOwned !== undefined
      ? new AsyncOutbound(transport, limits, events)
      : new StreamOutbound(transport, limits, events)

  /**
   * Makes room in the staging slab and says where it starts, or -1
   * @param size bytes wanted
   */
  public override reserve(size: number): number {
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
   * Drops everything waiting and refuses later writes
   * @param error why it stopped
   */
  public override fail(error: Error): void {
    if (this.failure === null) Upkeep.shared.forget(this)

    super.fail(error)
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
   * Gathers small pieces into one write and offers no more than the socket is likely to take
   * @param head first piece waiting
   */
  protected override offer(head: Uint8Array): boolean {
    const ownedTransport = this.ownedTransport
    const gathered = this.gather()
    const attempted = gathered > 0 ? gathered : head.length
    const taken =
      gathered > 0
        ? this.attempt(StreamOutbound.scratch, 0, gathered)
        : ownedTransport !== null &&
            this.entryArenas[this.head] === null &&
            this.entryLent[this.head] !== true
          ? this.attemptOwned(ownedTransport, head)
          : this.attempt(head, 0, attempted)
    if (taken < 0) return false

    this.consume(taken)
    if (taken < attempted) {
      this.appetite = Math.min(
        StreamOutbound.gatherLimit,
        Math.max(StreamOutbound.gatherFloor, taken * 2),
      )
      this.block()
      return false
    }

    if (this.appetite < StreamOutbound.gatherLimit) this.appetite *= 2
    return true
  }

  /**
   * Writes a staged run straight from the slab
   * @param from where the run starts
   * @param length how many bytes
   */
  protected override offerStaged(from: number, length: number): number {
    return this.attempt(this.staging, from, length)
  }

  /**
   * Gathers both runs into scratch for one write
   * @param prefix array the first run points into
   * @param borrowed array the second run points into
   */
  protected override pushPair(prefix: Uint8Array, borrowed: Uint8Array): void {
    const prefixFrom = this.prefixFrom
    const prefixLength = this.prefixTo - prefixFrom
    const borrowedFrom = this.borrowedFrom
    const borrowedLength = this.borrowedTo - borrowedFrom
    const total = prefixLength + borrowedLength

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
        this.dropPrefix()
        this.dropBorrowed()
        this.advance(taken)
        return
      }

      if (taken < prefixLength) {
        this.prefixFrom = prefixFrom + taken
      } else {
        this.dropPrefix()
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

    this.dropPrefix()
    this.advance(taken)
    if (this.failure !== null) return

    if (this.count === 0 && this.borrowedBytes === borrowed) {
      this.pushBorrowed(borrowed)
    } else if (this.size > 0) {
      this.push()
    }
  }

  /**
   * Gives reserved bytes back to the slab
   * @param unused bytes at the end that weren't needed
   */
  protected override rewind(unused: number): void {
    const arena = this.arena
    if (arena !== null && arena.top === this.stagedTo) arena.top -= unused
  }

  /**
   * Notes the socket refusing bytes and asks upkeep to keep an eye on it
   */
  protected override block(): void {
    this.blockedFor = 0
    super.block()
    this.watch()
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
}
