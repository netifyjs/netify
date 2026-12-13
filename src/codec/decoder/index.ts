import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import { ByteBuf, ByteBufPool } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import type { Channel } from '../../channel/index.ts'
import { DecoderError } from '../error/index.ts'

/**
 * Limits shared by every byte decoder
 */
export type DecoderOptions = {
  /**
   * Most bytes held between reads
   */
  readonly maxCumulation?: number

  /**
   * Hands frames out from a pool and takes them back after channelRead returns, true by default
   */
  readonly pooled?: boolean
}

/**
 * Base for decoders that buffer raw bytes to a whole message
 * @class
 */
export abstract class ByteToMessageDecoder<
  O = unknown,
> extends InboundHandlerAdapter {
  /**
   * 16 MiB of undecoded bytes before the peer is cut off
   */
  public static readonly defaultMaxCumulation: number = 16 * 1024 * 1024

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
   * Bytes held over from earlier reads, or null once drained
   */
  private cumulation: ByteBuf | null

  /**
   * Remaining incoming bytes waiting behind a stitched straddling frame, or null
   */
  private pendingNext: ByteBuf | null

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
   * Most bytes held between reads
   */
  private readonly maxCumulation: number

  /**
   * Output array for the outermost decode
   */
  private readonly scratch: O[]

  /**
   * How deep decodes are nested
   */
  private depth: number

  /**
   * Whether a decode loop is running
   */
  private busy: boolean

  /**
   * Whether this decoder was removed from its pipeline
   */
  private removed: boolean

  /**
   * Whether the latest decode proved no further complete frames remain in input
   */
  private exhausted: boolean

  /**
   * Messages of the outermost decode, or null once they're all handed on
   */
  private batch: readonly O[] | null

  /**
   * How many of the batch went on
   */
  private position: number

  /**
   * Where pooled frames come from, or null
   */
  private readonly pool: ByteBufPool | null

  /**
   * Messages decoded and held back by a pause
   */
  private held: O[]

  /**
   * Its place in the pipeline while a read waits to carry on, or null
   */
  private waiting: HandlerContext | null

  /**
   * Carries a paused read on once reads resume
   */
  private readonly proceed: () => void

  /**
   * @param options limits and pooling
   */
  public constructor(options: DecoderOptions = {}) {
    super()

    const reason = ByteToMessageDecoder.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.maxCumulation =
      options.maxCumulation ?? ByteToMessageDecoder.defaultMaxCumulation
    this.cumulation = null
    this.pendingNext = null
    this.tailFirst = null
    this.tailSecond = null
    this.tailSlot = 0
    this.scratch = []
    this.depth = 0
    this.busy = false
    this.removed = false
    this.exhausted = false
    this.batch = null
    this.position = 0
    this.pool = options.pooled === false ? null : new ByteBufPool()
    this.held = []
    this.waiting = null
    this.proceed = (): void => {
      const context = this.waiting
      this.waiting = null
      if (context !== null) this.process(context)
    }
  }

  /**
   * Bytes waiting for the rest of a message
   */
  protected get pendingBytes(): number {
    return this.cumulation?.readableBytes ?? 0
  }

  /**
   * Adds bytes and hands on every whole message they complete
   * @param context where messages go
   * @param message bytes, or anything else to pass on
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!(message instanceof ByteBuf)) {
      context.fireChannelRead(message)
      return
    }

    if (
      (this.busy || this.waiting !== null) &&
      (this.cumulation?.readableBytes ?? 0) +
        (this.pendingNext?.readableBytes ?? 0) +
        message.readableBytes >
        this.maxCumulation
    ) {
      this.dropPending()
      context.fireExceptionCaught(new DecoderError('Buffer is full'))
      void context.close()
      return
    }

    const held = this.cumulation
    if (
      held !== null &&
      !this.busy &&
      this.waiting === null &&
      this.nextFrameLength !== undefined
    ) {
      const frameLength = this.nextFrameLength(held, message)
      const needed = frameLength - held.readableBytes
      if (frameLength > 0 && needed > 0 && needed < message.readableBytes) {
        this.processStitched(context, held, message, frameLength, needed)
        return
      }
    }

    this.cumulate(message)
    if (this.busy || this.waiting !== null) return

    this.process(context)
  }

  /**
   * Decodes what's left one last time before passing the close on
   * @param context where messages go
   */
  public override channelInactive(context: HandlerContext): void {
    const nested = this.busy
    this.busy = true
    this.waiting = null
    try {
      if (nested) {
        this.dropPending()
      } else {
        this.release(context)
        this.run(context, true)
      }
    } finally {
      this.cumulation = null
      this.pendingNext = null
      this.tailFirst = null
      this.tailSecond = null
      this.busy = nested
    }

    context.fireChannelInactive()
  }

  /**
   * Hands bytes nobody decoded to whatever comes next
   * @param context its slot, on the way out
   */
  public handlerRemoved(context: HandlerContext): void {
    const input = this.cumulation
    const pending = this.pendingNext
    this.cumulation = null
    this.pendingNext = null
    this.tailFirst = null
    this.tailSecond = null
    this.waiting = null
    this.removed = true

    const held = this.held
    this.held = []
    if (
      held.length > 0 &&
      input !== null &&
      this.rewind?.(input, held[0] as O) === true
    ) {
      for (const message of held) ByteToMessageDecoder.recycle(message)
    } else {
      for (const message of held) context.fireChannelRead(message)
    }

    const batch = this.batch
    this.batch = null
    if (batch !== null && this.position < batch.length) {
      if (
        input !== null &&
        this.rewind?.(input, batch[this.position] as O) === true
      ) {
        for (let rest = this.position; rest < batch.length; rest++) {
          ByteToMessageDecoder.recycle(batch[rest])
        }
      } else {
        for (let rest = this.position; rest < batch.length; rest++) {
          const item = batch[rest]
          context.fireChannelRead(item)
          ByteToMessageDecoder.recycle(item)
        }
      }
    }

    if (input?.isReadable() === true) context.fireChannelRead(input.detach())
    if (pending?.isReadable() === true)
      context.fireChannelRead(pending.detach())
  }

  /**
   * Reads as many whole messages as the input holds
   * @param context the connection
   * @param input bytes so far
   * @param out where messages go
   */
  protected abstract decode(
    context: HandlerContext,
    input: ByteBuf,
    out: O[],
  ): void

  /**
   * Moves the reader back to a message decoded and not handed on, true if it did
   * @param input bytes it came from
   * @param message the first one not handed on
   */
  protected rewind?(input: ByteBuf, message: O): boolean

  /**
   * Total byte size of the next frame across prefix and incoming, or -1
   * @param prefix bytes held from earlier reads
   * @param incoming newly arrived bytes
   */
  protected nextFrameLength?(prefix: ByteBuf, incoming: ByteBuf): number

  /**
   * Whether pooled frame delivery is enabled
   */
  protected get isPooled(): boolean {
    return this.pool !== null
  }

  /**
   * Whether the outermost decode call is currently running
   */
  protected get isOutermost(): boolean {
    return this.depth === 1
  }

  /**
   * Whether this decoder has been removed from its pipeline
   */
  protected get isRemoved(): boolean {
    return this.removed
  }

  /**
   * Signals that no further complete messages remain in the current input
   */
  protected markExhausted(): void {
    this.exhausted = true
  }

  /**
   * True if the channel started closing or closed
   * @param channel connection being read
   */
  protected isClosed(channel: Channel): boolean {
    return !channel.isOpen
  }

  /**
   * Drops buffered bytes and held messages
   */
  protected dropPending(): void {
    this.cumulation = null
    this.pendingNext = null
    if (this.held.length > 0) {
      for (const item of this.held) ByteToMessageDecoder.recycle(item)
      this.held = []
    }
  }

  /**
   * Drops any cached tail slot backed by a retained array
   * @param bytes backing array kept by a caller
   */
  protected detachTail(bytes: Uint8Array): void {
    if (this.tailFirst?.array === bytes) this.tailFirst = null
    else if (this.tailSecond?.array === bytes) this.tailSecond = null
  }

  /**
   * True if cumulation was replaced, resized or extended during a direct delivery
   * @param input original buffer being scanned
   * @param bytes backing array observed before delivery
   * @param limit writer index observed before delivery
   */
  protected hasCumulationChanged(
    input: ByteBuf,
    bytes: Uint8Array,
    limit: number,
  ): boolean {
    return (
      this.cumulation !== input ||
      input.array !== bytes ||
      input.writerIndex !== limit
    )
  }

  /**
   * Takes a previously returned pooled frame or allocates an empty one bound to this decoder's pool
   * @param size frame payload size in bytes
   */
  protected createPooledFrame(size: number): ByteBuf {
    const pool = this.pool
    if (pool === null) return ByteBuf.wrap(new Uint8Array(0))

    return pool.take(size) ?? ByteBuf.forPool(pool)
  }

  /**
   * Reads what's left once the peer is gone
   * @param context the connection
   * @param input bytes so far
   * @param out where messages go
   */
  protected decodeLast(
    context: HandlerContext,
    input: ByteBuf,
    out: O[],
  ): void {
    this.decode(context, input, out)
  }

  /**
   * Raises the cumulation limit to fit a frame size
   * @param options what was given
   * @param frame largest frame the decoder takes
   */
  protected static sized<T extends DecoderOptions>(
    options: T,
    frame: number,
  ): T {
    if (options.maxCumulation !== undefined) return options
    if (!(frame > ByteToMessageDecoder.defaultMaxCumulation)) return options

    return {
      ...options,
      maxCumulation: Math.min(Math.ceil(frame), ByteBuf.defaultMaxCapacity),
    }
  }

  /**
   * Whether a frame size can never fit
   * @param options what was given
   * @param frame largest frame the decoder takes
   */
  protected static oversized(options: DecoderOptions, frame: number): boolean {
    return frame > (options.maxCumulation ?? ByteBuf.defaultMaxCapacity)
  }

  /**
   * A view of part of the input, pooled at the outermost level
   * @param input bytes so far
   * @param index where the frame starts
   * @param size how long it is
   */
  protected frameOf(input: ByteBuf, index: number, size: number): ByteBuf {
    const pool = this.pool
    if (pool === null || this.depth > 1) return input.slice(index, size)

    return input.sliceInto(
      index,
      size,
      pool.take(size) ?? ByteBuf.forPool(pool),
    )
  }

  /**
   * Takes the next bytes of the input as a frame
   * @param input bytes so far
   * @param size how long the frame is
   */
  protected takeFrame(input: ByteBuf, size: number): ByteBuf {
    const frame = this.frameOf(input, input.readerIndex, size)
    input.skipBytes(size)
    return frame
  }

  /**
   * Why the options can't be used, or null
   * @param options what was given
   */
  private static refusal(options: DecoderOptions): string | null {
    const limit =
      options.maxCumulation ?? ByteToMessageDecoder.defaultMaxCumulation
    if (!Number.isInteger(limit) || limit <= 0) return 'Buffer limit is invalid'
    if (limit > ByteBuf.defaultMaxCapacity) return 'Buffer limit is too large'

    return null
  }

  /**
   * Gives a pooled frame back, true if released back to its pool
   * @param message what went on
   */
  private static recycle(message: unknown): boolean {
    if (message instanceof ByteBuf && message.pooled) {
      return message.release() && !ByteBuf.debugFrames
    }

    return false
  }

  /**
   * Drops a cached tail slot if a delivered message may still reference it
   * @param message whatever went downstream
   */
  private detachTailOf(message: unknown): void {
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
   * Wraps anything a decoder threw
   * @param error what it threw
   */
  private static wrap(error: unknown): DecoderError {
    if (error instanceof DecoderError) return error

    return new DecoderError('Decoding failed', { cause: error })
  }

  /**
   * Adds new bytes to what's held
   * @param message the new bytes
   */
  private cumulate(message: ByteBuf): void {
    const pending = this.pendingNext
    if (pending !== null) {
      pending.detach()
      if (pending.writerIndex + message.readableBytes > pending.maxCapacity) {
        const size = pending.readableBytes + message.readableBytes
        const merged = ByteBuf.allocate(
          size,
          Math.max(size, ByteBuf.defaultMaxCapacity),
        )
        merged.writeBytes(pending, pending.readerIndex, pending.readableBytes)
        this.pendingNext = merged.writeBytes(message)
        return
      }

      pending.writeBytes(message)
      return
    }

    this.appendHeld(message)
  }

  /**
   * Appends bytes onto cumulation directly
   * @param message incoming bytes
   */
  private appendHeld(message: ByteBuf): void {
    const held = this.cumulation
    if (held === null) {
      this.cumulation =
        this.busy || this.waiting !== null ? message.detach() : message
      return
    }

    if (held.writerIndex + message.readableBytes > held.maxCapacity) {
      const size = held.readableBytes + message.readableBytes
      const merged = ByteBuf.allocate(
        size,
        Math.max(size, ByteBuf.defaultMaxCapacity),
      )
      merged.writeBytes(held, held.readerIndex, held.readableBytes)
      this.cumulation = merged.writeBytes(message)
      return
    }

    held.writeBytes(message)
  }

  /**
   * True if this decoder was removed from its pipeline
   */
  private wasRemoved(): boolean {
    return this.removed
  }

  /**
   * Reads and resets the exhausted flag after decode returns
   */
  private takeExhausted(): boolean {
    const value = this.exhausted
    this.exhausted = false
    return value
  }

  /**
   * Detaches and returns the remaining incoming bytes held behind a stitched frame, or null
   */
  private takePendingNext(): ByteBuf | null {
    const next = this.pendingNext
    this.pendingNext = null
    return next
  }

  /**
   * Finishes one straddling frame with minimal copy, then decodes the rest straight from message
   * @param context where messages go
   * @param held leftover partial frame
   * @param message fresh incoming buffer
   * @param frameLength full byte size of the straddling frame
   * @param needed bytes required from message to complete held
   */
  private processStitched(
    context: HandlerContext,
    held: ByteBuf,
    message: ByteBuf,
    frameLength: number,
    needed: number,
  ): void {
    if (held.writerIndex + needed > held.maxCapacity) {
      const target = ByteBuf.allocate(
        Math.max(frameLength, ByteToMessageDecoder.tailMinimum),
        Math.max(frameLength, ByteBuf.defaultMaxCapacity),
      )
      target.writeBytes(held, held.readerIndex, held.readableBytes)
      target.writeBytes(message, message.readerIndex, needed)
      this.cumulation = target
    } else {
      held.writeBytes(message, message.readerIndex, needed)
      if (held.capacity > ByteToMessageDecoder.tailRetainLimit) {
        if (held === this.tailFirst) this.tailFirst = null
        else if (held === this.tailSecond) this.tailSecond = null
      }
    }

    message.skipBytes(needed)
    this.pendingNext = message
    this.busy = true
    try {
      if (this.release(context) && this.run(context, false)) {
        const next = this.takePendingNext()
        if (next !== null && !this.isRemoved) {
          if (this.stopped(context)) {
            this.appendHeld(next.detach())
            this.defer(context)
          } else if (this.cumulation?.isReadable() === true) {
            this.appendHeld(next.detach())
            this.run(context, false)
          } else {
            this.cumulation = next
            this.run(context, false)
          }
        }
      } else {
        this.pendingNext = null
      }
    } finally {
      this.pendingNext = null
      this.busy = false
    }

    this.conclude(context)
  }

  /**
   * Decodes for as long as messages come out, returning false on decode failure
   * @param context where messages go
   * @param last whether the peer is gone
   */
  private run(context: HandlerContext, last: boolean): boolean {
    for (;;) {
      const input = this.cumulation
      if (input?.isReadable() !== true) return true

      const readerBefore = input.readerIndex
      const writerBefore = input.writerIndex
      const out: O[] = this.depth === 0 ? this.scratch : []
      out.length = 0
      this.exhausted = false

      let failure: DecoderError | null = null
      this.depth += 1
      try {
        if (last) this.decodeLast(context, input, out)
        else this.decode(context, input, out)
      } catch (error) {
        failure = ByteToMessageDecoder.wrap(error)
      }

      const exhausted = this.takeExhausted()
      const writerBeforeDeliver = input.writerIndex
      try {
        if (out.length > 0) this.deliver(context, out)
      } finally {
        this.depth -= 1
      }

      if (failure === null && this.stopped(context)) {
        this.defer(context)
        return true
      }

      if (failure !== null) {
        this.dropPending()
        context.fireExceptionCaught(failure)
        void context.close()
        return false
      }

      if (this.wasRemoved() || !input.isReadable()) return true
      if (
        exhausted &&
        !last &&
        this.cumulation === input &&
        input.writerIndex === writerBeforeDeliver
      ) {
        return true
      }

      if (
        this.cumulation === input &&
        input.readerIndex === readerBefore &&
        input.writerIndex === writerBefore
      ) {
        if (out.length > 0) throw new DecoderError('Decoder did not read')
        return true
      }
    }
  }

  /**
   * Hands decoded messages on, stopping if the decoder is taken out or closed
   * @param context where messages go
   * @param out what was decoded
   */
  private deliver(context: HandlerContext, out: O[]): void {
    const tracked = this.depth === 1 && this.batch === null
    const pool = this.pool
    const channel = context.channel
    const openBefore = channel.isOpen
    if (tracked) this.batch = out

    for (let index = 0; index < out.length; index++) {
      if (tracked) this.position = index + 1

      const message = out[index]
      context.fireChannelRead(message)
      if (pool !== null && !ByteToMessageDecoder.recycle(message)) {
        this.detachTailOf(message)
      }

      if (tracked && this.batch !== out) return

      if (openBefore && this.isClosed(channel)) {
        for (let rest = index + 1; rest < out.length; rest++) {
          ByteToMessageDecoder.recycle(out[rest])
        }

        out.length = 0
        if (tracked) this.batch = null
        this.dropPending()
        return
      }

      if (index + 1 < out.length && channel.isReadPaused && channel.isActive) {
        this.tailFirst = null
        this.tailSecond = null
        this.held = out.slice(index + 1)
        if (tracked) this.batch = null
        return
      }
    }

    if (tracked) this.batch = null
  }

  /**
   * Decodes and hands messages on until the input runs out or reads pause
   * @param context where messages go
   */
  private process(context: HandlerContext): void {
    this.busy = true
    try {
      if (this.release(context)) this.run(context, false)
    } finally {
      this.busy = false
    }

    this.conclude(context)
  }

  /**
   * Hands on messages a pause held back, false if reads paused again
   * @param context where messages go
   */
  private release(context: HandlerContext): boolean {
    const held = this.held
    if (held.length === 0) return true

    this.held = []
    this.depth += 1
    try {
      this.deliver(context, held)
    } finally {
      this.depth -= 1
    }

    if (!this.stopped(context)) return true

    this.defer(context)
    return false
  }

  /**
   * Whether reads paused on a live channel
   * @param context the connection
   */
  private stopped(context: HandlerContext): boolean {
    const channel = context.channel
    return channel.isReadPaused && channel.isActive
  }

  /**
   * Asks the channel to carry this read on once reads resume
   * @param context the connection
   */
  private defer(context: HandlerContext): void {
    if (this.waiting !== null) return
    if (this.held.length === 0 && this.cumulation?.isReadable() !== true) return

    this.waiting = context
    context.channel.deferRead(this.proceed)
  }

  /**
   * Compacts or drops what's held after a read, closing if too much piled up
   * @param context the connection
   */
  private conclude(context: HandlerContext): void {
    const input = this.cumulation
    if (input === null) return

    const held = input.readableBytes
    if (held === 0) {
      this.cumulation = null
      return
    }

    if (held > this.maxCumulation) {
      this.cumulation = null
      context.fireExceptionCaught(new DecoderError('Buffer is full'))
      void context.close()
      return
    }

    if (this.held.length > 0) {
      input.detach()
      return
    }

    if (input.readerIndex > 0 && input.readerIndex >= input.capacity / 2) {
      if (held <= ByteToMessageDecoder.tailHeadroomLimit) {
        const capacity = Math.max(held * 2, ByteToMessageDecoder.tailMinimum)
        const next = this.acquireTail(input, capacity)
        next.writeBytes(input, input.readerIndex, held)
        this.cumulation = next
      } else {
        this.cumulation = input.copy()
      }

      return
    }

    input.detach()
  }

  /**
   * Returns a ping-pong tail buffer big enough for a compacted leftover
   * @param input buffer being compacted
   * @param capacity minimum byte capacity needed
   */
  private acquireTail(input: ByteBuf, capacity: number): ByteBuf {
    if (this.pool === null || ByteBuf.debugFrames) {
      return ByteBuf.allocate(capacity)
    }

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
      candidate.capacity > ByteToMessageDecoder.tailRetainLimit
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
