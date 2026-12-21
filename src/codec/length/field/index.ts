import type { ByteBuf, Endian } from '../../../buffer/index.ts'
import type { LengthFieldLength } from '../width/index.ts'
import type { DecoderOptions } from '../../decoder/options/index.ts'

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
 * Reads and checks length fields for LengthFieldBasedFrameDecoder
 * @class
 */
export class LengthFieldReader {
  /**
   * Shared staging bytes for reading a length field split across two chunks
   */
  private static readonly splitScratch: Uint8Array = new Uint8Array(4)

  /**
   * Bytes before the length field
   */
  public readonly offset: number

  /**
   * Width of the length field in bytes
   */
  public readonly width: LengthFieldLength

  /**
   * Endianness of the length field
   */
  public readonly endian: Endian

  /**
   * Offset plus field width
   */
  public readonly headerLength: number

  /**
   * Inline reader selector, 0 for none
   */
  public readonly fast: 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7

  /**
   * Sets up field layout and inline reader mode
   * @param offset bytes before the length field
   * @param width byte width of the length field
   * @param endian field byte order
   */
  public constructor(offset: number, width: LengthFieldLength, endian: Endian) {
    this.offset = offset
    this.width = width
    this.endian = endian
    this.headerLength = offset + width
    this.fast = LengthFieldReader.layout(width, endian)
  }

  /**
   * Catches bad field sizes, offsets and limits up front
   * @param options what the caller passed in
   * @param oversized whether maxFrameLength exceeds the cumulation cap
   */
  public static refusal(
    options: LengthFieldOptions,
    oversized: boolean,
  ): string | null {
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

    if (oversized) return 'Frame limit is above the buffer limit'

    return null
  }

  /**
   * Reads an inline length field straight from the array
   * @param bytes the backing array
   * @param at where the field starts
   */
  public read(bytes: Uint8Array, at: number): number {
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
        return this.readOdd(bytes, at)
    }
  }

  /**
   * Peeks the length field out of a ByteBuf
   * @param input the buffer to peek into
   */
  public peek(input: ByteBuf): number {
    const index = input.readerIndex + this.offset
    if (this.fast === 0) return Number(input.getUint64(index, this.endian))

    return this.read(input.array, input.arrayOffset + index)
  }

  /**
   * Total byte length of the next frame across prefix and incoming, or -1
   * @param prefix leftover bytes from earlier reads
   * @param incoming newly arrived bytes
   * @param adjustment added to the decoded length
   * @param maxFrameLength upper bound on full frame length
   * @param strip bytes stripped from the front
   */
  public nextFrameLength(
    prefix: ByteBuf,
    incoming: ByteBuf,
    adjustment: number,
    maxFrameLength: number,
    strip: number,
  ): number {
    const prefixLength = prefix.readableBytes
    const total = prefixLength + incoming.readableBytes
    const header = this.headerLength
    if (total < header) return -1

    const rawLength =
      prefixLength >= header
        ? this.read(
            prefix.array,
            prefix.arrayOffset + prefix.readerIndex + this.offset,
          )
        : this.readSplit(prefix, incoming)

    const frameLength = rawLength + adjustment + header
    if (
      frameLength < header ||
      frameLength > maxFrameLength ||
      strip > frameLength ||
      total < frameLength
    ) {
      return -1
    }

    return frameLength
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
   * Reads a length field that spans the end of prefix and the start of incoming
   * @param prefix leftover bytes from earlier reads
   * @param incoming newly arrived bytes
   */
  private readSplit(prefix: ByteBuf, incoming: ByteBuf): number {
    const prefixLength = prefix.readableBytes
    const prefixBytes = prefix.array
    const prefixStart = prefix.arrayOffset + prefix.readerIndex
    const incomingBytes = incoming.array
    const incomingStart = incoming.arrayOffset + incoming.readerIndex
    const scratch = LengthFieldReader.splitScratch
    const width = this.width
    const offset = this.offset

    for (let index = 0; index < width; index++) {
      const position = offset + index
      scratch[index] =
        position < prefixLength
          ? (prefixBytes[prefixStart + position] ?? 0)
          : (incomingBytes[incomingStart + (position - prefixLength)] ?? 0)
    }

    return this.read(scratch, 0)
  }

  /**
   * Reads a 3 byte or little endian length
   * @param bytes the backing array
   * @param at where the field starts
   */
  private readOdd(bytes: Uint8Array, at: number): number {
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
}
