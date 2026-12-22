import { ByteBuf } from '../../../buffer/bytes/index.ts'
import type { Transport } from '../../transport/contract/index.ts'
import type { OwnedTransport } from '../../transport/owned/index.ts'
import { BumpSlab } from '../bump/index.ts'
import type { OutboundEvents } from '../events/index.ts'
import type { OutboundLimits } from '../limits/index.ts'
import { JoinedRun } from '../joined/index.ts'
import { OutboundQueue } from '../queue/index.ts'

/**
 * Sends to sockets that hold on to bytes after the write returns
 * @class
 */
export class AsyncOutbound extends OutboundQueue {
  /**
   * Socket that keeps the bytes it's given
   */
  private readonly owned: OwnedTransport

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
    if (this.ownedTransport === null) {
      throw new Error('Transport cannot take owned bytes')
    }

    this.owned = this.ownedTransport
  }

  /**
   * Makes room in the slab every channel shares and says where it starts, or -1
   * @param size bytes wanted
   */
  public override reserve(size: number): number {
    if (
      this.failure !== null ||
      size <= 0 ||
      size > OutboundQueue.stagingLimit ||
      this.size + size > this.limits.maxPendingBytes
    ) {
      return -1
    }

    if (
      this.stagedTo === this.stagedFrom ||
      !BumpSlab.shared.continues(this.staging, this.stagedTo, size)
    ) {
      this.seal()
      BumpSlab.shared.ensure(size)
      this.staging = BumpSlab.shared.bytes
      this.stagedFrom = BumpSlab.shared.used
      this.stagedTo = BumpSlab.shared.used
    }

    const offset = this.stagedTo
    this.stagedTo = offset + size
    BumpSlab.shared.used = this.stagedTo
    this.size += size
    return offset
  }

  /**
   * Sends a single gathered slice without corking
   */
  protected override pushQueue(): void {
    if (this.count > 1 && this.size <= BumpSlab.size) {
      const gathered = this.gather()
      if (gathered !== null && gathered.length === this.size) {
        const taken = this.attemptOwned(this.owned, gathered)
        if (taken < 0) return

        this.consume(taken)
        if (taken < gathered.length) this.block()
        return
      }
    }

    super.pushQueue()
  }

  /**
   * Copies a small borrowed run into the shared slab
   * @param bytes array the run points into
   */
  protected override pushBorrowed(bytes: Uint8Array): void {
    const from = this.borrowedFrom
    const length = this.borrowedTo - from
    if (length >= OutboundQueue.stagingLimit) {
      super.pushBorrowed(bytes)
      return
    }

    const slice = BumpSlab.shared.take(length)
    ByteBuf.copyBytes(bytes, from, slice, 0, length)
    this.dropBorrowed()
    this.sharedBytes = slice
    this.pushShared(slice)
  }

  /**
   * Gathers small pieces into a slice the socket can keep
   * @param head first piece waiting
   */
  protected override offer(head: Uint8Array): boolean {
    const bytes = this.gather() ?? this.kept(head)
    const attempted = bytes === null ? head.length : bytes.length
    const taken =
      bytes === null
        ? this.attempt(head, 0, attempted)
        : this.attemptOwned(this.owned, bytes)
    if (taken < 0) return false

    this.consume(taken)
    if (taken === attempted) return true

    this.block()
    return false
  }

  /**
   * Writes a staged run the socket can keep
   * @param from where the run starts
   * @param length how many bytes
   */
  protected override offerStaged(from: number, length: number): number {
    return this.attemptOwned(
      this.owned,
      this.staging.subarray(from, from + length),
    )
  }

  /**
   * Copies both runs into one slice, or queues them if they're too big
   * @param prefix array the first run points into
   * @param borrowed array the second run points into
   */
  protected override pushPair(prefix: Uint8Array, borrowed: Uint8Array): void {
    const prefixLength = this.prefixTo - this.prefixFrom
    const borrowedLength = this.borrowedTo - this.borrowedFrom
    const total = prefixLength + borrowedLength
    if (total > BumpSlab.size) {
      this.lend()
      this.push()
      return
    }

    const slice = BumpSlab.shared.take(total)
    ByteBuf.copyBytes(prefix, this.prefixFrom, slice, 0, prefixLength)
    ByteBuf.copyBytes(
      borrowed,
      this.borrowedFrom,
      slice,
      prefixLength,
      borrowedLength,
    )
    this.dropPrefix()
    this.dropBorrowed()
    this.sharedBytes = slice
    this.pushShared(slice)
  }

  /**
   * Gives reserved bytes back to the slab
   * @param unused bytes at the end that weren't needed
   */
  protected override rewind(unused: number): void {
    if (
      this.staging === BumpSlab.shared.bytes &&
      BumpSlab.shared.used === this.stagedTo
    ) {
      BumpSlab.shared.used -= unused
    }
  }

  /**
   * Copies leading pieces into one slice, or null
   */
  private gather(): Uint8Array | null {
    if (this.count < 2) return null

    const entryBytes = this.entryBytes
    const mask = this.mask
    const head = this.head
    const known = JoinedRun.shared.find(entryBytes, head, mask, this.count)
    if (known !== null) return known

    const first = entryBytes[head]
    const second = entryBytes[(head + 1) & mask]
    if (first === undefined || second === undefined) return null

    const limit = BumpSlab.size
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

    const slice = BumpSlab.shared.take(total)
    const entryHolds = this.entryHolds
    let allShared = true
    let offset = 0
    slot = head
    for (let seen = 0; seen < count; seen++) {
      const bytes = entryBytes[slot]
      if (bytes === undefined) break

      if (entryHolds[slot] !== 'shared') allShared = false
      if (bytes.length >= 24) {
        slice.set(bytes, offset)
      } else {
        ByteBuf.copyBytes(bytes, 0, slice, offset, bytes.length)
      }

      offset += bytes.length
      slot = (slot + 1) & mask
    }

    if (allShared) JoinedRun.shared.note(entryBytes, head, mask, count, slice)
    return slice
  }

  /**
   * The head as bytes the socket can keep, or null
   * @param head first piece waiting
   */
  private kept(head: Uint8Array): Uint8Array | null {
    if (this.entryHolds[this.head] === 'shared') return head

    const length = head.length
    if (length > BumpSlab.size) return null

    const copy = BumpSlab.shared.take(length)
    if (length >= 24) copy.set(head, 0)
    else ByteBuf.copyBytes(head, 0, copy, 0, length)

    return copy
  }
}
