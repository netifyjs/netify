import { ByteBuf } from '../../../buffer/index.ts'

/**
 * Buffers undecoded inbound bytes across reads and manages reusable tail slabs
 * @class
 */
export class CumulationBuffer {
  /**
   * Minimum capacity allocated for a compacted leftover tail
   */
  private static readonly tailMinimum: number = 256

  /**
   * Largest compacted leftover tail given extra stitch headroom
   */
  private static readonly tailHeadroomLimit: number = 4096

  /**
   * Maximum capacity kept in a reused tail slot
   */
  private static readonly tailRetainLimit: number = 8192

  /**
   * Bytes held over from earlier reads, or null
   */
  private active: ByteBuf | null

  /**
   * Monotonic counter bumped on every cumulation mutation
   */
  private revision: number

  /**
   * Remaining incoming bytes waiting behind a stitched straddling frame, or null
   */
  private pending: ByteBuf | null

  /**
   * First reusable tail buffer for straddling reads, or null
   */
  private tailFirst: ByteBuf | null

  /**
   * Second reusable tail buffer for straddling reads, or null
   */
  private tailSecond: ByteBuf | null

  /**
   * Next ping-pong tail slot to reuse
   */
  private tailSlot: 0 | 1

  /**
   * Starts empty with no buffered bytes or cached tails
   */
  public constructor() {
    this.active = null
    this.revision = 0
    this.pending = null
    this.tailFirst = null
    this.tailSecond = null
    this.tailSlot = 0
  }

  /**
   * Bytes held over from earlier reads, or null
   */
  public get current(): ByteBuf | null {
    return this.active
  }

  /**
   * Replaces the active cumulation buffer and bumps its version
   * @param value replacement buffer, or null
   */
  public set current(value: ByteBuf | null) {
    this.active = value
    this.revision = (this.revision + 1) | 0
  }

  /**
   * Current cumulation revision counter
   */
  public get version(): number {
    return this.revision
  }

  /**
   * Readable bytes currently waiting in the main buffer
   */
  public get readableBytes(): number {
    return this.current?.readableBytes ?? 0
  }

  /**
   * Total readable bytes across main and pending buffers
   */
  public get totalBytes(): number {
    return (
      (this.current?.readableBytes ?? 0) + (this.pending?.readableBytes ?? 0)
    )
  }

  /**
   * Adds new bytes to pending if stitching is active, otherwise to current
   * @param message incoming bytes
   * @param detach whether a fresh current buffer must be detached
   */
  public append(message: ByteBuf, detach: boolean): void {
    const pending = this.pending
    if (pending !== null) {
      pending.detach()
      if (pending.writerIndex + message.readableBytes > pending.maxCapacity) {
        const size = pending.readableBytes + message.readableBytes
        const merged = ByteBuf.allocate(
          size,
          Math.max(size, ByteBuf.defaultMaxCapacity),
        )
        merged.writeBytes(pending, pending.readerIndex, pending.readableBytes)
        this.pending = merged.writeBytes(message)
        return
      }

      pending.writeBytes(message)
      return
    }

    this.appendCurrent(message, detach)
  }

  /**
   * Appends bytes onto the main cumulation buffer directly
   * @param message incoming bytes
   * @param detach whether a fresh current buffer must be detached
   */
  public appendCurrent(message: ByteBuf, detach: boolean): void {
    const held = this.current
    if (held === null) {
      this.current = detach ? message.detach() : message
      return
    }

    if (held.writerIndex + message.readableBytes > held.maxCapacity) {
      const size = held.readableBytes + message.readableBytes
      const merged = ByteBuf.allocate(
        size,
        Math.max(size, ByteBuf.defaultMaxCapacity),
      )
      merged.writeBytes(held, held.readerIndex, held.readableBytes)
      this.current = merged.writeBytes(message)
      return
    }

    held.writeBytes(message)
    this.revision = (this.revision + 1) | 0
  }

  /**
   * Copies only the needed bytes to finish one straddling frame and parks the rest
   * @param held leftover partial frame
   * @param message fresh incoming buffer
   * @param frameLength full byte size of the straddling frame
   * @param needed bytes required from message to complete held
   */
  public stitch(
    held: ByteBuf,
    message: ByteBuf,
    frameLength: number,
    needed: number,
  ): void {
    if (held.writerIndex + needed > held.maxCapacity) {
      const target = ByteBuf.allocate(
        Math.max(frameLength, CumulationBuffer.tailMinimum),
        Math.max(frameLength, ByteBuf.defaultMaxCapacity),
      )
      target.writeBytes(held, held.readerIndex, held.readableBytes)
      target.writeBytes(message, message.readerIndex, needed)
      this.current = target
    } else {
      held.writeBytes(message, message.readerIndex, needed)
      this.revision = (this.revision + 1) | 0
      if (held.capacity > CumulationBuffer.tailRetainLimit) {
        if (held === this.tailFirst) this.tailFirst = null
        else if (held === this.tailSecond) this.tailSecond = null
      }
    }

    message.skipBytes(needed)
    this.pending = message
  }

  /**
   * Detaches and returns the remaining incoming bytes held behind a stitched frame, or null
   */
  public takePending(): ByteBuf | null {
    const next = this.pending
    this.pending = null
    return next
  }

  /**
   * Clears any pending buffer parked behind a stitched frame
   */
  public clearPending(): void {
    this.pending = null
  }

  /**
   * Drops buffered bytes without discarding cached tail slots
   */
  public drop(): void {
    this.current = null
    this.pending = null
  }

  /**
   * Drops buffered bytes and both cached tail slots
   */
  public clear(): void {
    this.current = null
    this.pending = null
    this.tailFirst = null
    this.tailSecond = null
  }

  /**
   * Clears both cached tail slots
   */
  public clearTails(): void {
    this.tailFirst = null
    this.tailSecond = null
  }

  /**
   * Drops any cached tail slot backed by a retained array
   * @param bytes backing array kept by a caller
   */
  public detachTail(bytes: Uint8Array): void {
    if (this.tailFirst?.array === bytes) this.tailFirst = null
    else if (this.tailSecond?.array === bytes) this.tailSecond = null
  }

  /**
   * Drops a cached tail slot if a delivered message may still reference it
   * @param message whatever went downstream
   */
  public detachTailOf(message: unknown): void {
    if (message instanceof ByteBuf) {
      this.detachTail(message.array)
    } else if (message instanceof Uint8Array) {
      if (this.tailFirst?.array.buffer === message.buffer) {
        this.tailFirst = null
      } else if (this.tailSecond?.array.buffer === message.buffer) {
        this.tailSecond = null
      }
    }
  }

  /**
   * Compacts, detaches or drops leftover bytes, returning false on overflow
   * @param maxCumulation most bytes allowed between reads
   * @param pooled whether pooled frame delivery is active
   * @param hasHeld whether paused messages still reference current
   */
  public compact(
    maxCumulation: number,
    pooled: boolean,
    hasHeld: boolean,
  ): boolean {
    const input = this.current
    if (input === null) return true

    const held = input.readableBytes
    if (held === 0) {
      this.current = null
      return true
    }

    if (held > maxCumulation) {
      this.current = null
      return false
    }

    if (hasHeld) {
      input.detach()
      return true
    }

    if (input.readerIndex > 0 && input.readerIndex >= input.capacity / 2) {
      if (held <= CumulationBuffer.tailHeadroomLimit) {
        const capacity = Math.max(held * 2, CumulationBuffer.tailMinimum)
        const next = this.acquireTail(input, capacity, pooled)
        next.writeBytes(input, input.readerIndex, held)
        this.current = next
      } else {
        this.current = input.copy()
      }

      return true
    }

    input.detach()
    return true
  }

  /**
   * Returns a ping-pong tail buffer big enough for a compacted leftover
   * @param input buffer being compacted
   * @param capacity minimum byte capacity needed
   * @param pooled whether tail reuse is enabled
   */
  private acquireTail(
    input: ByteBuf,
    capacity: number,
    pooled: boolean,
  ): ByteBuf {
    if (!pooled || ByteBuf.debugFrames) return ByteBuf.allocate(capacity)

    const slot: 0 | 1 =
      input === this.tailFirst
        ? 1
        : input === this.tailSecond
          ? 0
          : this.tailSlot
    this.tailSlot = slot === 0 ? 1 : 0

    let candidate = slot === 0 ? this.tailFirst : this.tailSecond
    if (
      candidate === null ||
      candidate.capacity < capacity ||
      candidate.capacity > CumulationBuffer.tailRetainLimit
    ) {
      candidate = ByteBuf.allocate(capacity)
      if (slot === 0) this.tailFirst = candidate
      else this.tailSecond = candidate
    } else {
      candidate.clear()
    }

    return candidate
  }
}
