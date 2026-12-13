import type { HandlerContext } from '../../channel/context/index.ts'
import { ByteToMessageDecoder, type DecoderOptions } from '../decoder/index.ts'
import { DecoderError } from '../error/index.ts'
import type { ByteBuf, Endian } from '../../buffer/index.ts'

/**
 * Byte widths a length field can have
 */
export type LengthFieldLength = 1 | 2 | 3 | 4 | 8

/**
 * Settings for LengthFieldBasedFrameDecoder
 */
export type LengthFieldOptions = DecoderOptions & {
  /**
   * Frames bigger than this get dropped and reported
   */
  readonly maxFrameLength: number

  /**
   * Where the length field starts, counted from the frame start
   */
  readonly lengthFieldOffset?: number

  /**
   * How many bytes the length takes up
   */
  readonly lengthFieldLength: LengthFieldLength

  /**
   * Added to the length field, for protocols that count the header too
   */
  readonly lengthAdjustment?: number

  /**
   * Bytes cut off the front of each frame, often the header
   */
  readonly initialBytesToStrip?: number

  /**
   * Big endian unless told otherwise
   */
  readonly endian?: Endian

  /**
   * Pass a read's frames on as one buffer, off by default
   */
  readonly joinFrames?: boolean
}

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
   * Bytes before the length field
   */
  private readonly lengthFieldOffset: number

  /**
   * Width of the length field in bytes
   */
  private readonly lengthFieldLength: LengthFieldLength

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
   * Endianness of the length field
   */
  private readonly endian: Endian

  /**
   * Offset plus field width
   */
  private readonly headerLength: number

  /**
   * Inline reader for lengthAt, 0 for none
   */
  private readonly fast: 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7

  /**
   * Shared staging bytes for reading a length field split across two chunks
   */
  private static readonly splitScratch: Uint8Array = new Uint8Array(4)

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
    this.lengthFieldOffset = options.lengthFieldOffset ?? 0
    this.lengthFieldLength = options.lengthFieldLength
    this.lengthAdjustment = options.lengthAdjustment ?? 0
    this.joinFrames = options.joinFrames ?? false
    this.initialBytesToStrip = options.initialBytesToStrip ?? 0
    this.endian = options.endian ?? 'big'
    this.headerLength = this.lengthFieldOffset + this.lengthFieldLength
    this.fast = LengthFieldBasedFrameDecoder.layout(
      this.lengthFieldLength,
      this.endian,
    )
    this.spare = null
  }

  /**
   * Picks the inline reader
   * @param width bytes in the field
   * @param endian its byte order
   */
  private static layout(
    width: LengthFieldLength,
    endian: Endian,
  ): 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 {
    if (width === 8) return 0
    if (width === 1 || endian === 'big') return width

    return width === 2 ? 5 : width === 3 ? 6 : 7
  }

  /**
   * Catches bad field sizes, offsets and limits up front
   * @param options what the caller passed in
   */
  private refusal(options: LengthFieldOptions): string | null {
    const offset = options.lengthFieldOffset ?? 0
    const strip = options.initialBytesToStrip ?? 0

    if (![1, 2, 3, 4, 8].includes(options.lengthFieldLength)) {
      return 'Length field size is invalid'
    }

    if (!Number.isInteger(options.maxFrameLength)) {
      return 'Frame length is invalid'
    }

    if (options.maxFrameLength <= 0) return 'Frame length is invalid'
    if (!Number.isInteger(options.lengthAdjustment ?? 0)) {
      return 'Length adjustment is invalid'
    }

    if (!Number.isInteger(offset) || offset < 0) return 'Offset is invalid'
    if (!Number.isInteger(strip) || strip < 0) return 'Strip is invalid'
    if (options.joinFrames === true && strip > 0) {
      return 'Joined frames keep their header'
    }

    if (offset + options.lengthFieldLength > options.maxFrameLength) {
      return 'Length field is past the frame limit'
    }

    if (ByteToMessageDecoder.oversized(options, options.maxFrameLength)) {
      return 'Frame limit is above the buffer limit'
    }

    return null
  }

  /**
   * Slices out every whole frame, falling back to one at a time for errors and odd layouts
   * @param context unused here
   * @param input bytes gathered so far
   * @param out where finished frames go
   */
  protected decode(
    context: HandlerContext,
    input: ByteBuf,
    out: ByteBuf[],
  ): void {
    if (this.fast === 0) {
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
    if (this.fast === 4) {
      return this.scanDirectBig4(context, input, start, limit)
    }

    const bytes = input.array
    const arrayOffset = input.arrayOffset
    const base = arrayOffset + this.lengthFieldOffset
    const header = this.headerLength
    const strip = this.initialBytesToStrip
    const adjustment = this.lengthAdjustment + header
    const maxFrameLength = this.maxFrameLength
    const channel = context.channel
    const openBefore = channel.isOpen

    let at = start
    let frame = this.spare
    this.spare = null

    while (limit - at >= header) {
      const frameLength = this.lengthAt(bytes, base + at) + adjustment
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

      if (this.isRemoved || this.hasCumulationChanged(input, bytes, limit)) {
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
    const bytes = input.array
    const arrayOffset = input.arrayOffset
    const base = arrayOffset + this.lengthFieldOffset
    const header = this.headerLength
    const strip = this.initialBytesToStrip
    const adjustment = this.lengthAdjustment + header
    const maxFrameLength = this.maxFrameLength
    const channel = context.channel
    const openBefore = channel.isOpen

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

      if (this.isRemoved || this.hasCumulationChanged(input, bytes, limit)) {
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
    const bytes = input.array
    const base = input.arrayOffset + this.lengthFieldOffset
    const header = this.headerLength
    const strip = this.initialBytesToStrip

    const join = this.joinFrames

    let at = start
    while (limit - at >= header) {
      const frameLength =
        this.lengthAt(bytes, base + at) + this.lengthAdjustment + header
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
   * Total byte length of the next frame across prefix and incoming, or -1
   * @param prefix leftover bytes from earlier reads
   * @param incoming newly arrived bytes
   */
  protected override nextFrameLength(
    prefix: ByteBuf,
    incoming: ByteBuf,
  ): number {
    if (this.fast === 0 || this.joinFrames) return -1

    const prefixLength = prefix.readableBytes
    const total = prefixLength + incoming.readableBytes
    const header = this.headerLength
    if (total < header) return -1

    const fieldEnd = this.lengthFieldOffset + this.lengthFieldLength
    const rawLength =
      prefixLength >= fieldEnd
        ? this.lengthAt(
            prefix.array,
            prefix.arrayOffset + prefix.readerIndex + this.lengthFieldOffset,
          )
        : this.splitLength(prefix, incoming)

    const frameLength = rawLength + this.lengthAdjustment + header
    if (
      frameLength < header ||
      frameLength > this.maxFrameLength ||
      this.initialBytesToStrip > frameLength ||
      total < frameLength
    ) {
      return -1
    }

    return frameLength
  }

  /**
   * Reads a length field that spans the end of prefix and the start of incoming
   * @param prefix leftover bytes from earlier reads
   * @param incoming newly arrived bytes
   */
  private splitLength(prefix: ByteBuf, incoming: ByteBuf): number {
    const prefixLength = prefix.readableBytes
    const prefixBytes = prefix.array
    const prefixStart = prefix.arrayOffset + prefix.readerIndex
    const incomingBytes = incoming.array
    const incomingStart = incoming.arrayOffset + incoming.readerIndex
    const scratch = LengthFieldBasedFrameDecoder.splitScratch
    const width = this.lengthFieldLength
    const offset = this.lengthFieldOffset

    for (let index = 0; index < width; index++) {
      const position = offset + index
      scratch[index] =
        position < prefixLength
          ? (prefixBytes[prefixStart + position] ?? 0)
          : (incomingBytes[incomingStart + (position - prefixLength)] ?? 0)
    }

    return this.lengthAt(scratch, 0)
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
   * Reads an inline length field straight from the array
   * @param bytes the backing array
   * @param at where the field starts
   */
  private lengthAt(bytes: Uint8Array, at: number): number {
    switch (this.fast) {
      case 1:
        return bytes[at] ?? 0
      case 2:
        return (((bytes[at] ?? 0) << 8) | (bytes[at + 1] ?? 0)) >>> 0
      case 4:
        return (
          (((bytes[at] ?? 0) << 24) |
            ((bytes[at + 1] ?? 0) << 16) |
            ((bytes[at + 2] ?? 0) << 8) |
            (bytes[at + 3] ?? 0)) >>>
          0
        )
      default:
        return this.oddLengthAt(bytes, at)
    }
  }

  /**
   * Reads a 3 byte or little endian length
   * @param bytes the backing array
   * @param at where the field starts
   */
  private oddLengthAt(bytes: Uint8Array, at: number): number {
    const first = bytes[at] ?? 0
    const second = bytes[at + 1] ?? 0
    const third = bytes[at + 2] ?? 0

    switch (this.fast) {
      case 3:
        return (first << 16) | (second << 8) | third
      case 5:
        return (second << 8) | first
      case 6:
        return (third << 16) | (second << 8) | first
      default:
        return (
          (((bytes[at + 3] ?? 0) << 24) |
            (third << 16) |
            (second << 8) |
            first) >>>
          0
        )
    }
  }

  /**
   * Waits for the header and body, then slices out one frame
   * @param input bytes gathered so far
   * @param out where finished frames go
   */
  private decodeOne(input: ByteBuf, out: ByteBuf[]): void {
    const headerLength = this.headerLength
    const readable = input.readableBytes
    if (readable < headerLength) return

    const frameLength =
      this.peekLength(input) + this.lengthAdjustment + headerLength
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

  /**
   * Peeks the length field
   * @param input the buffer to peek into
   */
  private peekLength(input: ByteBuf): number {
    const index = input.readerIndex + this.lengthFieldOffset
    if (this.fast === 0) return Number(input.getUint64(index, this.endian))

    return this.lengthAt(input.array, input.arrayOffset + index)
  }
}
