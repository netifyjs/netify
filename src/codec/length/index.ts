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
   * Endianness used when reading the length
   */
  private readonly endian: Endian

  /**
   * Rest of an oversized frame we're still skipping over
   */
  private discardRemaining: number

  /**
   * Offset plus field width
   */
  private readonly headerLength: number

  /**
   * Inline reader for lengthAt, 0 for none
   */
  private readonly fast: 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7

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

    const reason = LengthFieldBasedFrameDecoder.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.maxFrameLength = options.maxFrameLength
    this.lengthFieldOffset = options.lengthFieldOffset ?? 0
    this.lengthFieldLength = options.lengthFieldLength
    this.lengthAdjustment = options.lengthAdjustment ?? 0
    this.joinFrames = options.joinFrames ?? false
    this.initialBytesToStrip = options.initialBytesToStrip ?? 0
    this.endian = options.endian ?? 'big'
    this.discardRemaining = 0
    this.headerLength = this.lengthFieldOffset + this.lengthFieldLength
    this.fast = LengthFieldBasedFrameDecoder.layout(
      this.lengthFieldLength,
      this.endian,
    )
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
  private static refusal(options: LengthFieldOptions): string | null {
    const offset = options.lengthFieldOffset ?? 0
    const strip = options.initialBytesToStrip ?? 0

    if (![1, 2, 3, 4, 8].includes(options.lengthFieldLength)) {
      return 'Length field size is invalid'
    }

    if (!Number.isInteger(options.maxFrameLength)) {
      return 'Frame length is invalid'
    }

    if (options.maxFrameLength <= 0) return 'Frame length is invalid'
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
    if (this.discardRemaining > 0 || this.fast === 0) {
      this.decodeOne(input, out)
      return
    }

    const start = input.readerIndex
    const end = this.scan(input, start, start + input.readableBytes, out)
    if (end > start) input.skipBytes(end - start)
    else this.decodeOne(input, out)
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
      if (!valid || limit - at < frameLength) break
      if (!join) out.push(this.frameOf(input, at + strip, frameLength - strip))
      at += frameLength
    }

    if (join && at > start) out.push(this.frameOf(input, start, at - start))
    return at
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
    if (this.discardRemaining > 0) {
      this.discard(input)
      return
    }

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
      this.discardRemaining = frameLength
      this.discard(input)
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

  /**
   * Skips as much of the oversized frame as has arrived
   * @param input bytes to skip through
   */
  private discard(input: ByteBuf): void {
    const size = Math.min(this.discardRemaining, input.readableBytes)

    input.skipBytes(size)
    this.discardRemaining -= size
  }
}
