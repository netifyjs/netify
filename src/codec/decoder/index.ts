import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import { ByteBuf, ByteBufPool } from '../../buffer/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { resolved } from '../../channel/resolved/index.ts'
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
   * Hands frames out from a pool and takes them back once channelRead settles, true by default
   */
  readonly pooled?: boolean
}

/**
 * How the loop carries on after one decode pass
 */
type After = 'continue' | 'stop' | 'stuck'

/**
 * Base for decoders that buffer raw bytes until a whole message is in
 * @class
 */
export abstract class ByteToMessageDecoder<
  O = unknown,
> extends InboundHandlerAdapter {
  /**
   * Bytes held over from earlier reads, or null once drained
   */
  private cumulation: ByteBuf | null

  /**
   * 16 MiB of undecoded bytes before we give up on the peer
   */
  public static readonly defaultMaxCumulation: number = 16 * 1024 * 1024

  /**
   * Most bytes held between reads
   */
  private readonly maxCumulation: number

  /**
   * Output array for the outermost step
   */
  private scratch: O[]

  /**
   * How deep the steps are nested
   */
  private depth: number

  /**
   * Decoding a read
   */
  private busy: boolean

  /**
   * Bytes arrived mid read
   */
  private fed: boolean

  /**
   * Set when a downstream handler went async during the last step
   */
  private waiting: Promise<void> | null

  /**
   * Messages from the outermost step still being delivered, or null
   */
  private batch: readonly O[] | null

  /**
   * How many of batch have been handed on
   */
  private position: number

  /**
   * Buffer pool for frameOf, or null
   */
  private readonly pool: ByteBufPool | null

  /**
   * Starts with nothing buffered
   * @param options buffering and pooling
   */
  public constructor(options: DecoderOptions = {}) {
    super()

    const reason = ByteToMessageDecoder.misfit(options)
    if (reason !== null) throw new RangeError(reason)

    this.maxCumulation =
      options.maxCumulation ?? ByteToMessageDecoder.defaultMaxCumulation
    this.cumulation = null
    this.scratch = []
    this.depth = 0
    this.busy = false
    this.fed = false
    this.waiting = null
    this.batch = null
    this.position = 0
    this.pool = options.pooled === false ? null : new ByteBufPool()
  }

  /**
   * What's wrong with the buffer limit, or null
   * @param options what the caller passed in
   */
  private static misfit(options: DecoderOptions): string | null {
    const limit =
      options.maxCumulation ?? ByteToMessageDecoder.defaultMaxCumulation

    if (!Number.isInteger(limit) || limit <= 0) return 'Buffer limit is invalid'
    if (limit > ByteBuf.defaultMaxCapacity) return 'Buffer limit is too large'

    return null
  }

  /**
   * Options with a limit that fits one frame
   * @param options what the caller passed in
   * @param frame the biggest frame plus whatever ends it
   */
  protected static sized<T extends DecoderOptions>(
    options: T,
    frame: number,
  ): T {
    if (options.maxCumulation !== undefined) return options
    if (!(frame > ByteToMessageDecoder.defaultMaxCumulation)) return options

    return {
      ...options,
      /**
       * Fits the biggest frame
       */
      maxCumulation: Math.min(Math.ceil(frame), ByteBuf.defaultMaxCapacity),
    }
  }

  /**
   * Frame too big to ever buffer
   * @param options what the caller passed in
   * @param frame the biggest frame plus whatever ends it
   */
  protected static oversized(options: DecoderOptions, frame: number): boolean {
    return frame > (options.maxCumulation ?? ByteBuf.defaultMaxCapacity)
  }

  /**
   * A frame over part of input, pooled when that's on
   * @param input the buffer being decoded
   * @param index where the frame starts in input
   * @param size bytes in the frame
   */
  protected frameOf(input: ByteBuf, index: number, size: number): ByteBuf {
    const pool = this.pool
    if (pool === null || this.depth > 1) return input.slice(index, size)

    return input.sliceInto(index, size, pool.take() ?? ByteBuf.forPool(pool))
  }

  /**
   * Reads a frame off the front of input, pooled when that's on
   * @param input the buffer being decoded
   * @param size bytes in the frame
   */
  protected takeFrame(input: ByteBuf, size: number): ByteBuf {
    const frame = this.frameOf(input, input.readerIndex, size)

    input.skipBytes(size)
    return frame
  }

  /**
   * Gives back every frame from index on, once the rest won't be delivered
   * @param out the step's messages
   * @param index first one to give back
   */
  private static recycleFrom(out: readonly unknown[], index: number): void {
    for (let at = index; at < out.length; at++) {
      ByteToMessageDecoder.recycle(out[at])
    }
  }

  /**
   * Gives a delivered frame back to its pool
   * @param message what was delivered
   */
  private static recycle(message: unknown): void {
    if (message instanceof ByteBuf && message.pooled) message.release()
  }

  /**
   * Releases the frame after its handler, or null
   * @param result what the handler returned
   * @param message the frame it was given
   */
  private static after(
    result: Promise<void>,
    message: unknown,
  ): Promise<void> | null {
    if (result !== resolved) return ByteToMessageDecoder.held(result, message)

    ByteToMessageDecoder.recycle(message)
    return null
  }

  /**
   * Releases the frame after an async handler
   * @param result what the handler returned
   * @param message the frame it was given
   */
  private static async held(
    result: Promise<void>,
    message: unknown,
  ): Promise<void> {
    try {
      await result
    } finally {
      ByteToMessageDecoder.recycle(message)
    }
  }

  /**
   * How many buffered bytes haven't been consumed yet
   */
  protected get pendingBytes(): number {
    return this.cumulation?.readableBytes ?? 0
  }

  /**
   * Buffers bytes and decodes what it can
   * @param context where decoded messages go
   * @param message anything that isn't a ByteBuf passes straight through
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (!(message instanceof ByteBuf)) return context.fireChannelRead(message)

    this.cumulate(message)
    if (this.busy) {
      this.fed = true
      return resolved
    }

    this.busy = true
    let running: Promise<void>
    try {
      running = this.run(context, false)
    } catch (error) {
      this.conclude()
      throw error
    }

    if (running !== resolved) return running

    const full = this.conclude()
    if (full !== null) throw full
    return resolved
  }

  /**
   * Gives decodeLast a go at the leftovers before passing the close on
   * @param context the handler's context
   */
  public override channelInactive(context: HandlerContext): Promise<void> {
    const nested = this.busy
    this.busy = true

    let running: Promise<void>
    try {
      running = this.run(context, true)
    } catch (error) {
      running = Promise.reject(ByteToMessageDecoder.wrap(error))
    }

    if (running === resolved) {
      this.shut(nested)
      return context.fireChannelInactive()
    }

    return running.finally((): Promise<void> => {
      this.shut(nested)
      return context.fireChannelInactive()
    })
  }

  /**
   * Hands any leftover bytes to the next handler when this one is removed
   * @param context where the leftovers go
   */
  public handlerRemoved(context: HandlerContext): Promise<void> {
    const input = this.cumulation
    this.cumulation = null

    const batch = this.batch
    if (
      batch !== null &&
      input !== null &&
      this.position < batch.length &&
      this.rewind?.(input, batch[this.position] as O) === true
    ) {
      this.batch = null
    }

    return input?.isReadable() === true
      ? context.fireChannelRead(input)
      : resolved
  }

  /**
   * Pull as many whole messages out of the buffer as you can, leaving partial ones
   * @param context the handler's context
   * @param input bytes gathered so far
   * @param out push finished messages here
   */
  protected abstract decode(
    context: HandlerContext,
    input: ByteBuf,
    out: O[],
  ): void

  /**
   * Moves the reader back to where a message from the last decode started, false if it can't
   * @param input the buffer that decode read from
   * @param message the first one not handed on
   */
  protected rewind?(input: ByteBuf, message: O): boolean

  /**
   * Called once the channel closes, defaults to a normal decode
   * @param context the handler's context
   * @param input whatever was left in the buffer
   * @param out push finished messages here
   */
  protected decodeLast(
    context: HandlerContext,
    input: ByteBuf,
    out: O[],
  ): void {
    this.decode(context, input, out)
  }

  /**
   * Adopts the first buffer as is and appends later ones to it
   * @param message the freshly read chunk
   */
  private cumulate(message: ByteBuf): void {
    const held = this.cumulation
    if (held === null) {
      this.cumulation = message.detach()
      return
    }

    if (held.writerIndex + message.readableBytes > held.maxCapacity) {
      this.cumulation = ByteToMessageDecoder.merge(held, message)
      return
    }

    held.writeBytes(message)
  }

  /**
   * Merges both into a new buffer
   * @param held what was buffered
   * @param message the freshly read chunk
   */
  private static merge(held: ByteBuf, message: ByteBuf): ByteBuf {
    const size = held.readableBytes + message.readableBytes
    const merged = ByteBuf.allocate(
      size,
      Math.max(size, ByteBuf.defaultMaxCapacity),
    )

    merged.writeBytes(held, held.readerIndex, held.readableBytes)
    return merged.writeBytes(message)
  }

  /**
   * Keeps decoding until there's nothing left, only going async if a handler does
   * @param context passed through to decode
   * @param last true when draining after close
   */
  private run(context: HandlerContext, last: boolean): Promise<void> {
    for (;;) {
      const after = this.step(context, last)
      const waiting = this.waiting
      if (waiting !== null) {
        this.waiting = null
        return this.resume(waiting, after, context, last)
      }

      if (after === 'stuck') throw new DecoderError('Decoder did not read')
      if (this.fed) this.fed = false
      else if (after === 'stop' || this.pendingBytes === 0) return resolved
    }
  }

  /**
   * The async half of run, picked up after a handler returned a promise
   * @param waiting the pending delivery to wait for first
   * @param after what the step that went async decided
   * @param context passed through to decode
   * @param last true when draining after close
   */
  private async resume(
    waiting: Promise<void>,
    after: After,
    context: HandlerContext,
    last: boolean,
  ): Promise<void> {
    let pending: Promise<void> | null = waiting
    let next = after

    try {
      for (;;) {
        if (pending !== null) await pending
        if (next === 'stuck') throw new DecoderError('Decoder did not read')
        if (next === 'stop' && !this.fed) break

        this.fed = false
        next = this.step(context, last)
        pending = this.waiting
        this.waiting = null
      }
    } catch (error) {
      if (!last) this.conclude()
      throw error
    }

    if (last) return
    const full = this.conclude()
    if (full !== null) throw full
  }

  /**
   * One decode call plus delivery of whatever it produced
   * @param context passed through to decode
   * @param last uses decodeLast when true
   */
  private step(context: HandlerContext, last: boolean): After {
    const input = this.cumulation
    if (input?.isReadable() !== true) return 'stop'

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

    const progressed = input.readableBytes !== before
    const produced = out.length
    try {
      this.waiting = this.deliver(context, out, failure)
    } finally {
      this.depth -= 1
    }

    return ByteToMessageDecoder.next(progressed, produced, failure)
  }

  /**
   * Read nothing but produced messages means the decoder is stuck
   * @param progressed whether the reader index moved
   * @param produced how many messages came out
   * @param failure what decode threw, or null
   */
  private static next(
    progressed: boolean,
    produced: number,
    failure: DecoderError | null,
  ): After {
    if (progressed) return 'continue'
    if (failure !== null || produced === 0) return 'stop'

    return 'stuck'
  }

  /**
   * Makes sure whatever was thrown ends up as a DecoderError
   * @param error anything decode threw
   */
  private static wrap(error: unknown): DecoderError {
    if (error instanceof DecoderError) return error

    return new DecoderError('Decoding failed', { cause: error })
  }

  /**
   * Fires each message then any error, falling back to async when a handler awaits
   * @param context where to fire them
   * @param out messages from this step
   * @param failure reported after the messages, or null
   */
  private deliver(
    context: HandlerContext,
    out: readonly O[],
    failure: DecoderError | null,
  ): Promise<void> | null {
    const tracked = this.depth === 1 && this.batch === null
    if (tracked) this.batch = out

    for (let index = 0; index < out.length; index++) {
      if (tracked) this.position = index + 1
      const message = out[index]
      const result = context.fireChannelRead(message)
      if (tracked && this.batch !== out) {
        ByteToMessageDecoder.recycleFrom(out, index + 1)
        return ByteToMessageDecoder.after(result, message)
      }

      if (result !== resolved) {
        if (out === this.scratch) this.scratch = []
        return this.deliverLater(result, context, out, index + 1, failure)
      }

      ByteToMessageDecoder.recycle(message)
    }

    if (tracked) this.batch = null
    if (failure === null) return null

    const reported = context.fireExceptionCaught(failure)
    return reported === resolved ? null : reported
  }

  /**
   * Delivers the rest one at a time once a handler went async
   * @param first the promise that broke the sync run
   * @param context where to fire them
   * @param out messages from this step
   * @param start first message not yet delivered
   * @param failure reported at the end, or null
   */
  private async deliverLater(
    first: Promise<void>,
    context: HandlerContext,
    out: readonly O[],
    start: number,
    failure: DecoderError | null,
  ): Promise<void> {
    const tracked = this.batch === out
    try {
      await first
      if (tracked && this.batch !== out) {
        ByteToMessageDecoder.recycleFrom(out, start - 1)
        return
      }

      ByteToMessageDecoder.recycle(out[start - 1])

      for (let index = start; index < out.length; index++) {
        if (tracked) this.position = index + 1
        const message = out[index]
        await context.fireChannelRead(message)
        if (tracked && this.batch !== out) {
          ByteToMessageDecoder.recycleFrom(out, index)
          return
        }

        ByteToMessageDecoder.recycle(message)
      }
    } finally {
      if (tracked && this.batch === out) this.batch = null
    }

    if (failure !== null) await context.fireExceptionCaught(failure)
  }

  /**
   * Ends a read, the overflow error or null
   */
  private conclude(): DecoderError | null {
    this.busy = false
    this.fed = false

    const input = this.cumulation
    if (input === null) return null

    const held = input.readableBytes
    if (held === 0) {
      this.cumulation = null
    } else if (held > this.maxCumulation) {
      this.cumulation = null
      return new DecoderError('Buffer is full')
    } else if (
      input.readerIndex > 0 &&
      input.readerIndex >= input.capacity / 2
    ) {
      this.cumulation = input.copy()
    }

    return null
  }

  /**
   * Ends the last run and drops the rest
   * @param nested whether a read was still going
   */
  private shut(nested: boolean): void {
    this.cumulation = null
    this.busy = nested
  }
}
