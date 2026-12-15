import type { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { ByteToMessageDecoder } from '../../decoder/base/index.ts'
import { DecoderError } from '../../error/index.ts'
import { LengthFieldReader } from '../field/index.ts'
import type { LengthFieldOptions } from '../options/index.ts'

/**
 * Frames bytes by reading a length prefix out of each header
 * @class
 */
export class LengthFieldBasedFrameDecoder extends ByteToMessageDecoder<ByteBuf> {
  /**
   * Anything over this gets skipped and reported
   */
  private readonly maxFrameLength: number

  /**
   * Length field layout and reader
   */
  private readonly field: LengthFieldReader

  /**
   * Added to whatever the length field says
   */
  private readonly lengthAdjustment: number

  /**
   * Frames in a read go out together
   */
  private readonly joinFrames: boolean

  /**
   * Stripped off the front before a frame is passed on
   */
  private readonly initialBytesToStrip: number

  /**
   * Single reusable pooled frame wrapper for direct delivery, or null
   */
  private spare: ByteBuf | null

  /**
   * Sets up a decoder for length prefixed frames
   * @param options field layout and limits
   */
  public constructor(options: LengthFieldOptions) {
    super(
      ByteToMessageDecoder.sized<LengthFieldOptions>(
        options,
        options.maxFrameLength,
      ),
    )

    const reason = this.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.maxFrameLength = options.maxFrameLength
    this.field = new LengthFieldReader(
      options.lengthFieldOffset ?? 0,
      options.lengthFieldLength,
      options.endian ?? 'big',
    )
    this.lengthAdjustment = options.lengthAdjustment ?? 0
    this.joinFrames = options.joinFrames ?? false
    this.initialBytesToStrip = options.initialBytesToStrip ?? 0
    this.spare = null
  }

  /**
   * Catches bad field sizes, offsets and limits up front
   * @param options what the caller passed in
   */
  private refusal(options: LengthFieldOptions): string | null {
    return LengthFieldReader.refusal(
      options,
      ByteToMessageDecoder.oversized(options, options.maxFrameLength),
    )
  }

  /**
   * Slices out every whole frame, falling back to one at a time for errors and odd layouts
   * @param context pipeline slot
   * @param input bytes gathered so far
   * @param out where finished frames go
   */
  protected decode(
    context: HandlerContext,
    input: ByteBuf,
    out: ByteBuf[],
  ): void {
    if (this.field.fast === 0) {
      this.decodeOne(input, out)
      return
    }

    if (this.isPooled && !this.joinFrames && this.isOutermost) {
      const start = input.readerIndex
      const progressed = this.scanDirect(
        context,
        input,
        start,
        start + input.readableBytes,
      )
      if (!progressed && !this.isRemoved) this.decodeOne(input, out)
      return
    }

    const start = input.readerIndex
    const end = this.scan(input, start, start + input.readableBytes, out)
    if (end > start) input.skipBytes(end - start)
    else this.decodeOne(input, out)
  }

  /**
   * Total byte length of the next frame across prefix and incoming, or -1
   * @param prefix leftover bytes from earlier reads
   * @param incoming newly arrived bytes
   */
  protected override nextFrameLength(
    prefix: ByteBuf,
    incoming: ByteBuf,
  ): number {
    if (this.field.fast === 0 || this.joinFrames) return -1

    return this.field.nextFrameLength(
      prefix,
      incoming,
      this.lengthAdjustment,
      this.maxFrameLength,
      this.initialBytesToStrip,
    )
  }

  /**
   * Puts the reader back at the start of a frame that was sliced from input
   * @param input the buffer
   * @param frame the frame
   */
  protected override rewind(input: ByteBuf, frame: ByteBuf): boolean {
    const start =
      frame.arrayOffset - input.arrayOffset - this.initialBytesToStrip
    if (frame.array !== input.array || start < 0) return false

    input.readerIndex = start
    return true
  }

  /**
   * Delivers every whole valid frame straight through one reused ByteBuf wrapper
   * @param context pipeline slot
   * @param input buffered bytes
   * @param start starting reader index
   * @param limit writer index
   */
  private scanDirect(
    context: HandlerContext,
    input: ByteBuf,
    start: number,
    limit: number,
  ): boolean {
    const field = this.field
    if (field.fast === 4) {
      return this.scanDirectBig4(context, input, start, limit)
    }

    const bytes = input.array
    const arrayOffset = input.arrayOffset
    const base = arrayOffset + field.offset
    const header = field.headerLength
    const strip = this.initialBytesToStrip
    const adjustment = this.lengthAdjustment + header
    const maxFrameLength = this.maxFrameLength
    const channel = context.channel
    const openBefore = channel.isOpen
    const version = this.cumulationVersion

    let at = start
    let frame = this.spare
    this.spare = null

    while (limit - at >= header) {
      const frameLength = field.read(bytes, base + at) + adjustment
      if (
        frameLength < header ||
        frameLength > maxFrameLength ||
        strip > frameLength
      ) {
        this.park(frame)
        return at > start
      }

      if (limit - at < frameLength) {
        this.park(frame)
        this.markExhausted()
        return true
      }

      const next = at + frameLength
      input.setReaderIndexUnchecked(next)

      const payloadSize = frameLength - strip
      const slice = frame ?? this.createPooledFrame(payloadSize)
      frame = null
      slice.rebindSlice(bytes, arrayOffset + at + strip, payloadSize)
      context.fireChannelRead(slice)
      if (slice.releaseInline()) frame = slice
      else this.detachTail(bytes)

      at = next
      if (openBefore && this.isClosed(channel)) {
        this.park(frame)
        this.dropPending()
        return true
      }

      if (this.isRemoved || this.hasCumulationChanged(version)) {
        this.park(frame)
        return true
      }

      if (at < limit && channel.isReadPaused && channel.isActive) {
        this.park(frame)
        return true
      }
    }

    this.park(frame)
    this.markExhausted()
    return true
  }

  /**
   * Direct frame delivery specialised for 4-byte big-endian length prefixes
   * @param context pipeline slot
   * @param input buffered bytes
   * @param start starting reader index
   * @param limit writer index
   */
  private scanDirectBig4(
    context: HandlerContext,
    input: ByteBuf,
    start: number,
    limit: number,
  ): boolean {
    const field = this.field
    const bytes = input.array
    const arrayOffset = input.arrayOffset
    const base = arrayOffset + field.offset
    const header = field.headerLength
    const strip = this.initialBytesToStrip
    const adjustment = this.lengthAdjustment + header
    const maxFrameLength = this.maxFrameLength
    const channel = context.channel
    const openBefore = channel.isOpen
    const version = this.cumulationVersion

    let at = start
    let frame = this.spare
    this.spare = null

    while (limit - at >= header) {
      const fieldAt = base + at
      const rawLength =
        (((bytes[fieldAt] ?? 0) << 24) |
          ((bytes[fieldAt + 1] ?? 0) << 16) |
          ((bytes[fieldAt + 2] ?? 0) << 8) |
          (bytes[fieldAt + 3] ?? 0)) >>>
        0
      const frameLength = rawLength + adjustment
      if (
        frameLength < header ||
        frameLength > maxFrameLength ||
        strip > frameLength
      ) {
        this.park(frame)
        return at > start
      }

      if (limit - at < frameLength) {
        this.park(frame)
        this.markExhausted()
        return true
      }

      const next = at + frameLength
      input.setReaderIndexUnchecked(next)

      const payloadSize = frameLength - strip
      const slice = frame ?? this.createPooledFrame(payloadSize)
      frame = null
      slice.rebindSlice(bytes, arrayOffset + at + strip, payloadSize)
      context.fireChannelRead(slice)
      if (slice.releaseInline()) frame = slice
      else this.detachTail(bytes)

      at = next
      if (openBefore && this.isClosed(channel)) {
        this.park(frame)
        this.dropPending()
        return true
      }

      if (this.isRemoved || this.hasCumulationChanged(version)) {
        this.park(frame)
        return true
      }

      if (at < limit && channel.isReadPaused && channel.isActive) {
        this.park(frame)
        return true
      }
    }

    this.park(frame)
    this.markExhausted()
    return true
  }

  /**
   * Drops backing references and caches a released frame wrapper for later reads
   * @param frame released frame wrapper, or null
   */
  private park(frame: ByteBuf | null): void {
    if (frame === null) return

    frame.clearBacking()
    this.spare = frame
  }

  /**
   * Slices out every whole, valid frame in one pass and returns where it stopped
   * @param input the buffer
   * @param start reader position
   * @param limit writer position
   * @param out where frames go
   */
  private scan(
    input: ByteBuf,
    start: number,
    limit: number,
    out: ByteBuf[],
  ): number {
    const field = this.field
    const bytes = input.array
    const base = input.arrayOffset + field.offset
    const header = field.headerLength
    const strip = this.initialBytesToStrip
    const join = this.joinFrames

    let at = start
    while (limit - at >= header) {
      const frameLength =
        field.read(bytes, base + at) + this.lengthAdjustment + header
      const valid =
        frameLength >= header &&
        frameLength <= this.maxFrameLength &&
        strip <= frameLength
      if (!valid) break

      if (limit - at < frameLength) {
        this.markExhausted()
        break
      }

      if (!join) out.push(this.frameOf(input, at + strip, frameLength - strip))
      at += frameLength
    }

    if (limit - at < header) this.markExhausted()
    if (join && at > start) out.push(this.frameOf(input, start, at - start))
    return at
  }

  /**
   * Waits for the header and body, then slices out one frame
   * @param input bytes gathered so far
   * @param out where finished frames go
   */
  private decodeOne(input: ByteBuf, out: ByteBuf[]): void {
    const field = this.field
    const headerLength = field.headerLength
    const readable = input.readableBytes
    if (readable < headerLength) return

    const frameLength = field.peek(input) + this.lengthAdjustment + headerLength
    if (frameLength < headerLength) {
      input.skipBytes(headerLength)
      throw new DecoderError('Frame length is invalid')
    }

    if (frameLength > this.maxFrameLength) {
      throw new DecoderError('Frame is too large')
    }

    if (readable < frameLength) return
    if (this.initialBytesToStrip > frameLength) {
      input.skipBytes(frameLength)
      throw new DecoderError('Strip is past the frame length')
    }

    const strip = this.initialBytesToStrip
    if (strip > 0) input.skipBytes(strip)
    out.push(input.readSlice(frameLength - strip))
  }
}
