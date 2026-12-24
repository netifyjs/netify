import { ByteBuf, ByteBufPool } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import type { Channel } from '../../../channel/index.ts'
import { DecoderError } from '../../../error/index.ts'
import { CumulationBuffer } from '../cumulation/index.ts'
import { DeliveryQueue } from '../delivery/index.ts'
import type { DecoderOptions } from '../options/index.ts'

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
   * Undecoded byte buffer and reusable tail slabs
   */
  private readonly buffer: CumulationBuffer

  /**
   * Tracks active batches and messages paused by backpressure
   */
  private readonly delivery: DeliveryQueue<O>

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
   * Whether pooled frame delivery is enabled
   */
  private readonly pooled: boolean

  /**
   * Lazily created pool for frame delivery, or null
   */
  private pool: ByteBufPool | null

  /**
   * Lazily created callback resuming paused reads, or null
   */
  private proceed: (() => void) | null

  /**
   * @param options limits and pooling
   */
  public constructor(options: DecoderOptions = {}) {
    super()

    const reason = ByteToMessageDecoder.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.buffer = new CumulationBuffer()
    this.delivery = new DeliveryQueue<O>()
    this.maxCumulation =
      options.maxCumulation ?? ByteToMessageDecoder.defaultMaxCumulation
    this.scratch = []
    this.depth = 0
    this.busy = false
    this.removed = false
    this.exhausted = false
    this.pooled = options.pooled !== false
    this.pool = null
    this.proceed = null
  }

  /**
   * Bytes waiting for the rest of a message
   */
  protected get pendingBytes(): number {
    return this.buffer.readableBytes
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
      (this.busy || this.delivery.isWaiting) &&
      this.buffer.totalBytes + message.readableBytes > this.maxCumulation
    ) {
      this.dropPending()
      context.fireExceptionCaught(new DecoderError('Buffer is full'))
      void context.close()
      return
    }

    const held = this.buffer.current
    if (
      held !== null &&
      !this.busy &&
      !this.delivery.isWaiting &&
      this.nextFrameLength !== undefined
    ) {
      const frameLength = this.nextFrameLength(held, message)
      const needed = frameLength - held.readableBytes
      if (frameLength > 0 && needed > 0 && needed < message.readableBytes) {
        this.processStitched(context, held, message, frameLength, needed)
        return
      }
    }

    this.buffer.append(message, this.busy || this.delivery.isWaiting)
    if (this.busy || this.delivery.isWaiting) return

    this.process(context)
  }

  /**
   * Decodes what's left one last time before passing the close on
   * @param context where messages go
   */
  public override channelInactive(context: HandlerContext): void {
    const nested = this.busy
    this.busy = true
    this.delivery.clearWaiting()
    try {
      if (nested) {
        this.dropPending()
      } else {
        this.release(context)
        this.run(context, true)
      }
    } finally {
      this.buffer.clear()
      this.busy = nested
    }

    context.fireChannelInactive()
  }

  /**
   * Hands bytes nobody decoded to whatever comes next
   * @param context its slot, on the way out
   */
  public handlerRemoved(context: HandlerContext): void {
    const input = this.buffer.current
    const pending = this.buffer.takePending()
    this.buffer.clear()
    this.delivery.clearWaiting()
    this.removed = true

    this.delivery.drainRemoved(
      context,
      input,
      this.rewind !== undefined
        ? (source: ByteBuf, item: O): boolean =>
            this.rewind?.(source, item) === true
        : null,
    )

    if (input?.isReadable() === true) context.fireChannelRead(input.detach())
    if (pending?.isReadable() === true) {
      context.fireChannelRead(pending.detach())
    }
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
    return this.pooled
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
    this.buffer.drop()
    this.delivery.dropHeld()
  }

  /**
   * Drops any cached tail slot backed by a retained array
   * @param bytes backing array kept by a caller
   */
  protected detachTail(bytes: Uint8Array): void {
    this.buffer.detachTail(bytes)
  }

  /**
   * Current revision counter for the active cumulation buffer
   */
  protected get cumulationVersion(): number {
    return this.buffer.version
  }

  /**
   * True if cumulation was replaced, resized or extended during a direct delivery
   * @param version cumulation version observed before delivery
   */
  protected hasCumulationChanged(version: number): boolean {
    return this.buffer.version !== version
  }

  /**
   * Takes a previously returned pooled frame or allocates an empty one bound to this decoder's pool
   * @param size frame payload size in bytes
   */
  protected createPooledFrame(size: number): ByteBuf {
    const pool = this.ensurePool()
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
    if (!this.pooled || this.depth > 1) return input.slice(index, size)

    const pool = this.ensurePool()
    if (pool === null) return input.slice(index, size)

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
   * Wraps anything a decoder threw
   * @param error what it threw
   */
  private static wrap(error: unknown): DecoderError {
    if (error instanceof DecoderError) return error

    return new DecoderError('Decoding failed', { cause: error })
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
    this.buffer.stitch(held, message, frameLength, needed)
    this.busy = true
    try {
      if (this.release(context) && this.run(context, false)) {
        const next = this.buffer.takePending()
        if (next !== null && !this.isRemoved) {
          if (DeliveryQueue.stopped(context)) {
            this.buffer.appendCurrent(next.detach(), true)
            this.defer(context)
          } else if (this.buffer.current?.isReadable() === true) {
            this.buffer.appendCurrent(next.detach(), true)
            this.run(context, false)
          } else {
            this.buffer.current = next
            this.run(context, false)
          }
        }
      } else {
        this.buffer.clearPending()
      }
    } finally {
      this.buffer.clearPending()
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
      const input = this.buffer.current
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
        if (out.length > 0) {
          this.delivery.deliver(
            context,
            out,
            this.depth === 1,
            this.pooled,
            this.buffer,
          )
        }
      } finally {
        this.depth -= 1
      }

      if (failure === null && DeliveryQueue.stopped(context)) {
        this.defer(context)
        return true
      }

      if (failure !== null) {
        this.dropPending()
        context.fireExceptionCaught(failure)
        void context.close()
        return false
      }

      if (this.isRemoved || !input.isReadable()) return true
      if (
        exhausted &&
        !last &&
        this.buffer.current === input &&
        input.writerIndex === writerBeforeDeliver
      ) {
        return true
      }

      if (
        this.buffer.current === input &&
        input.readerIndex === readerBefore &&
        input.writerIndex === writerBefore
      ) {
        if (out.length > 0) throw new DecoderError('Decoder did not read')
        return true
      }
    }
  }

  /**
   * Decodes and hands messages on while input remains and reads stay open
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
    if (!this.delivery.hasHeld) return true

    const held = this.delivery.takeHeld()
    this.depth += 1
    try {
      this.delivery.deliver(
        context,
        held,
        this.depth === 1,
        this.pooled,
        this.buffer,
      )
    } finally {
      this.depth -= 1
    }

    if (!DeliveryQueue.stopped(context)) return true

    this.defer(context)
    return false
  }

  /**
   * Lazily allocates the frame pool on first use, or null
   */
  private ensurePool(): ByteBufPool | null {
    if (!this.pooled) return null
    this.pool ??= new ByteBufPool()

    return this.pool
  }

  /**
   * Asks the channel to carry this read on once reads resume
   * @param context the connection
   */
  private defer(context: HandlerContext): void {
    this.proceed ??= (): void => {
      const waiting = this.delivery.takeWaiting()
      if (waiting !== null) this.process(waiting)
    }

    this.delivery.defer(
      context,
      this.buffer.current?.isReadable() === true,
      this.proceed,
    )
  }

  /**
   * Compacts or drops what's held after a read, closing if too much piled up
   * @param context the connection
   */
  private conclude(context: HandlerContext): void {
    if (
      this.buffer.compact(
        this.maxCumulation,
        this.pooled,
        this.delivery.hasHeld,
      )
    ) {
      return
    }

    context.fireExceptionCaught(new DecoderError('Buffer is full'))
    void context.close()
  }
}
