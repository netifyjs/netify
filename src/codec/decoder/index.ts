import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import { ByteBuf, ByteBufPool } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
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
   * Bytes held over from earlier reads, or null once drained
   */
  private cumulation: ByteBuf | null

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
    this.scratch = []
    this.depth = 0
    this.busy = false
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
      (this.cumulation?.readableBytes ?? 0) + message.readableBytes >
        this.maxCumulation
    ) {
      this.cumulation = null
      for (const item of this.held) ByteToMessageDecoder.recycle(item)
      this.held = []
      context.fireExceptionCaught(new DecoderError('Buffer is full'))
      void context.close()
      return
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
      this.release(context)
      this.run(context, true)
    } finally {
      this.cumulation = null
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
    this.cumulation = null
    this.waiting = null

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

    if (input?.isReadable() === true) context.fireChannelRead(input)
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
   * Gives a pooled frame back
   * @param message what went on
   */
  private static recycle(message: unknown): void {
    if (message instanceof ByteBuf && message.pooled) message.release()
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
    const held = this.cumulation
    if (held === null) {
      this.cumulation = message.detach()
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
   * Decodes for as long as messages come out
   * @param context where messages go
   * @param last whether the peer is gone
   */
  private run(context: HandlerContext, last: boolean): void {
    for (;;) {
      const input = this.cumulation
      if (input?.isReadable() !== true) return

      const before = input.readableBytes
      const out: O[] = this.depth === 0 ? this.scratch : []
      out.length = 0

      let failure: DecoderError | null = null
      this.depth += 1
      try {
        if (last) this.decodeLast(context, input, out)
        else this.decode(context, input, out)
      } catch (error) {
        failure = ByteToMessageDecoder.wrap(error)
      }

      try {
        this.deliver(context, out)
      } finally {
        this.depth -= 1
      }

      if (failure === null && this.stopped(context)) {
        this.defer(context)
        return
      }

      if (failure !== null) {
        this.cumulation = null
        for (const item of this.held) ByteToMessageDecoder.recycle(item)
        this.held = []
        context.fireExceptionCaught(failure)
        void context.close()
        return
      }

      if (!input.isReadable()) return

      if (input.readableBytes === before) {
        if (out.length > 0) throw new DecoderError('Decoder did not read')
        return
      }
    }
  }

  /**
   * Hands decoded messages on, stopping if the decoder is taken out
   * @param context where messages go
   * @param out what was decoded
   */
  private deliver(context: HandlerContext, out: readonly O[]): void {
    const tracked = this.depth === 1 && this.batch === null
    const pool = this.pool
    const channel = context.channel
    if (tracked) this.batch = out

    for (let index = 0; index < out.length; index++) {
      if (tracked) this.position = index + 1

      const message = out[index]
      context.fireChannelRead(message)
      if (pool !== null) ByteToMessageDecoder.recycle(message)

      if (index + 1 < out.length && channel.isReadPaused && channel.isActive) {
        this.held = out.slice(index + 1)
        if (tracked) this.batch = null
        return
      }

      if (tracked && this.batch !== out) return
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

    if (input.readerIndex > 0 && input.readerIndex >= input.capacity / 2) {
      this.cumulation = input.copy()
    }
  }
}
