import type { HandlerContext } from '../../channel/context/index.ts'
import { ByteToMessageDecoder, type DecoderOptions } from '../decoder/index.ts'
import { DecoderError } from '../error/index.ts'
import type { ByteBuf } from '../../buffer/index.ts'

/**
 * Settings for DelimiterBasedFrameDecoder
 */
export type DelimiterOptions = DecoderOptions & {
  /**
   * Frames longer than this get thrown away
   */
  readonly maxFrameLength: number

  /**
   * Any of these marks the end of a frame
   */
  readonly delimiters: readonly Uint8Array[]

  /**
   * Leaves the delimiter off the frame, on by default
   */
  readonly stripDelimiter?: boolean
}

/**
 * Cuts frames at whichever delimiter comes first
 * @class
 */
export class DelimiterBasedFrameDecoder extends ByteToMessageDecoder<ByteBuf> {
  /**
   * Handy preset for NUL terminated frames
   */
  public static readonly nulDelimiter: readonly Uint8Array[] = [
    Uint8Array.of(0),
  ]

  /**
   * Preset for lines, CRLF listed first so it wins over a bare LF
   */
  public static readonly lineDelimiter: readonly Uint8Array[] = [
    Uint8Array.of(13, 10),
    Uint8Array.of(10),
  ]

  /**
   * Frame length cap, not counting the delimiter
   */
  private readonly maxFrameLength: number

  /**
   * Delimiters to look for
   */
  private readonly delimiters: readonly Uint8Array[]

  /**
   * Whether frames come out without their delimiter
   */
  private readonly stripDelimiter: boolean

  /**
   * Tail bytes that might start a delimiter
   */
  private readonly tail: number

  /**
   * Single-byte delimiter value, or -1 for multi-byte or multiple delimiters
   */
  private readonly singleByte: number

  /**
   * Whether the delimiters are CRLF and LF
   */
  private readonly lineMode: boolean

  /**
   * Delimiter that ended the last frame
   */
  private matched: Uint8Array

  /**
   * Its index in the list
   */
  private lead: number

  /**
   * Readable bytes already searched without a match
   */
  private searched: number

  /**
   * Single reusable pooled frame wrapper for direct delivery, or null
   */
  private spare: ByteBuf | null

  /**
   * Sets up a decoder for the given delimiters
   * @param options delimiters and length cap
   */
  public constructor(options: DelimiterOptions) {
    const longest = DelimiterBasedFrameDecoder.longest(options.delimiters)
    super(
      ByteToMessageDecoder.sized<DelimiterOptions>(
        options,
        options.maxFrameLength + longest,
      ),
    )

    const reason = this.refusal(options, longest)
    if (reason !== null) throw new RangeError(reason)

    this.maxFrameLength = options.maxFrameLength
    this.delimiters = options.delimiters
    this.stripDelimiter = options.stripDelimiter ?? true
    this.tail = longest - 1
    const first = options.delimiters[0]
    const second = options.delimiters[1]
    this.singleByte =
      options.delimiters.length === 1 && first?.length === 1
        ? (first[0] ?? -1)
        : -1
    this.lineMode =
      options.delimiters.length === 2 &&
      first?.length === 2 &&
      first[0] === 13 &&
      first[1] === 10 &&
      second?.length === 1 &&
      second[0] === 10
    this.matched = first ?? Uint8Array.of(0)
    this.lead = 0
    this.searched = 0
    this.spare = null
  }

  /**
   * Length of the longest delimiter
   * @param delimiters the ones to look for
   */
  private static longest(delimiters: readonly Uint8Array[]): number {
    if (delimiters === DelimiterBasedFrameDecoder.lineDelimiter) return 2
    if (delimiters === DelimiterBasedFrameDecoder.nulDelimiter) return 1

    let longest = 0
    for (const delimiter of delimiters) {
      if (delimiter.length > longest) longest = delimiter.length
    }

    return longest
  }

  /**
   * Whether a delimiter hides inside another
   * @param delimiters the ones to look for
   */
  private static overlapping(delimiters: readonly Uint8Array[]): boolean {
    return delimiters.some((outer: Uint8Array, rank: number): boolean => {
      const start = Buffer.from(
        outer.buffer,
        outer.byteOffset,
        outer.length - 1,
      )

      return delimiters.some(
        (inner: Uint8Array, other: number): boolean =>
          other !== rank && start.includes(inner),
      )
    })
  }

  /**
   * What's wrong with the options, or null
   * @param options what the caller passed in
   * @param longest length of the longest delimiter
   */
  private refusal(options: DelimiterOptions, longest: number): string | null {
    if (!Number.isInteger(options.maxFrameLength)) {
      return 'Frame length is invalid'
    }

    if (options.maxFrameLength <= 0) return 'Frame length is invalid'
    if (options.delimiters.length === 0) return 'Delimiter is missing'
    if (
      options.delimiters !== DelimiterBasedFrameDecoder.lineDelimiter &&
      options.delimiters !== DelimiterBasedFrameDecoder.nulDelimiter
    ) {
      if (
        options.delimiters.some((value: Uint8Array): boolean => !value.length)
      ) {
        return 'Delimiter is empty'
      }

      if (
        options.delimiters.length > 1 &&
        DelimiterBasedFrameDecoder.overlapping(options.delimiters)
      ) {
        return 'Delimiters overlap'
      }
    }

    if (
      ByteToMessageDecoder.oversized(options, options.maxFrameLength + longest)
    ) {
      return 'Frame limit is above the buffer limit'
    }

    return null
  }

  /**
   * Pulls out the frame before the nearest delimiter
   * @param context unused here
   * @param input bytes gathered so far
   * @param out where finished frames go
   */
  protected decode(
    context: HandlerContext,
    input: ByteBuf,
    out: ByteBuf[],
  ): void {
    const singleByte = this.singleByte
    if (singleByte >= 0) {
      if (this.isPooled && this.isOutermost) {
        this.decodeByteDirect(context, input, singleByte)
        return
      }

      this.decodeByte(input, out, singleByte)
      return
    }

    if (this.lineMode) {
      if (this.isPooled && this.isOutermost) {
        this.decodeLinesDirect(context, input)
        return
      }

      this.decodeLines(input, out)
      return
    }

    for (;;) {
      const from =
        input.readerIndex +
        Math.max(0, Math.min(this.searched, input.readableBytes) - this.tail)
      const index = this.nearest(input, from)
      if (index === -1) {
        this.overflow(input)
        return
      }

      this.searched = 0

      const frameLength = index - input.readerIndex
      const delimiterLength = this.matched.length
      if (frameLength > this.maxFrameLength) {
        throw new DecoderError('Frame is too large')
      }

      if (this.stripDelimiter) {
        out.push(this.takeFrame(input, frameLength))
        input.skipBytes(delimiterLength)
      } else {
        out.push(this.takeFrame(input, frameLength + delimiterLength))
      }
    }
  }

  /**
   * Total byte length of the next straddling frame across prefix and incoming, or -1
   * @param prefix leftover bytes from earlier reads
   * @param incoming newly arrived bytes
   */
  protected override nextFrameLength(
    prefix: ByteBuf,
    incoming: ByteBuf,
  ): number {
    const delimiter =
      this.singleByte >= 0 ? this.singleByte : this.lineMode ? 10 : -1
    if (delimiter === -1) return -1

    const prefixLength = prefix.readableBytes
    if (this.searched < prefixLength) return -1

    const found = incoming.indexOf(delimiter)
    if (found === -1) return -1

    const frameLength = prefixLength + (found - incoming.readerIndex) + 1
    if (frameLength > this.maxFrameLength + this.tail + 1) return -1

    return frameLength
  }

  /**
   * Delivers every complete single-byte framed slice through one reused wrapper
   * @param context pipeline slot
   * @param input bytes gathered so far
   * @param byte delimiter byte
   */
  private decodeByteDirect(
    context: HandlerContext,
    input: ByteBuf,
    byte: number,
  ): void {
    const max = this.maxFrameLength
    const strip = this.stripDelimiter
    const channel = context.channel
    const bytes = input.array
    const limit = input.writerIndex

    let frame = this.spare
    this.spare = null

    for (;;) {
      const start = input.readerIndex
      const readable = limit - start
      if (readable === 0) {
        this.park(frame)
        return
      }

      const from = start + Math.min(this.searched, readable)
      const index = input.indexOf(byte, from)
      if (index === -1) {
        this.park(frame)
        this.overflow(input)
        return
      }

      this.searched = 0
      const frameLength = index - start
      if (frameLength > max) {
        this.park(frame)
        throw new DecoderError('Frame is too large')
      }

      const sliceLength = strip ? frameLength : frameLength + 1
      const next = index + 1
      input.readerIndex = next

      const slice = frame ?? this.createPooledFrame(sliceLength)
      frame = null
      input.sliceInto(start, sliceLength, slice)
      context.fireChannelRead(slice)
      if (slice.releaseInline()) frame = slice

      if (this.isRemoved || this.hasCumulationChanged(input, bytes, limit)) {
        this.park(frame)
        return
      }

      if (next < limit && channel.isReadPaused && channel.isActive) {
        this.park(frame)
        return
      }
    }
  }

  /**
   * Delivers every complete CRLF or LF line through one reused wrapper
   * @param context pipeline slot
   * @param input bytes gathered so far
   */
  private decodeLinesDirect(context: HandlerContext, input: ByteBuf): void {
    const max = this.maxFrameLength
    const strip = this.stripDelimiter
    const channel = context.channel
    const bytes = input.array
    const base = input.arrayOffset
    const limit = input.writerIndex

    let frame = this.spare
    this.spare = null

    for (;;) {
      const start = input.readerIndex
      const readable = limit - start
      if (readable === 0) {
        this.park(frame)
        return
      }

      const from = start + Math.min(this.searched, readable)
      const lf = input.indexOf(10, from)
      if (lf === -1) {
        this.park(frame)
        this.overflow(input)
        return
      }

      this.searched = 0
      const crlf = lf > start && bytes[base + lf - 1] === 13
      const frameLength = (crlf ? lf - 1 : lf) - start
      const delimiterLength = crlf ? 2 : 1
      if (frameLength > max) {
        this.park(frame)
        throw new DecoderError('Frame is too large')
      }

      const sliceLength = strip ? frameLength : frameLength + delimiterLength
      const next = lf + 1
      input.readerIndex = next

      const slice = frame ?? this.createPooledFrame(sliceLength)
      frame = null
      input.sliceInto(start, sliceLength, slice)
      context.fireChannelRead(slice)
      if (slice.releaseInline()) frame = slice

      if (this.isRemoved || this.hasCumulationChanged(input, bytes, limit)) {
        this.park(frame)
        return
      }

      if (next < limit && channel.isReadPaused && channel.isActive) {
        this.park(frame)
        return
      }
    }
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
   * Extracts every complete frame ended by a single byte
   * @param input bytes gathered so far
   * @param out where finished frames go
   * @param byte delimiter byte
   */
  private decodeByte(input: ByteBuf, out: ByteBuf[], byte: number): void {
    const max = this.maxFrameLength
    const strip = this.stripDelimiter

    for (;;) {
      const start = input.readerIndex
      const readable = input.readableBytes
      if (readable === 0) return

      const from = start + Math.min(this.searched, readable)
      const index = input.indexOf(byte, from)
      if (index === -1) {
        this.overflow(input)
        return
      }

      this.searched = 0
      const frameLength = index - start
      if (frameLength > max) throw new DecoderError('Frame is too large')

      if (strip) {
        out.push(this.takeFrame(input, frameLength))
        input.skipBytes(1)
      } else {
        out.push(this.takeFrame(input, frameLength + 1))
      }
    }
  }

  /**
   * Extracts every complete CRLF or LF line in one pass per line
   * @param input bytes gathered so far
   * @param out where finished frames go
   */
  private decodeLines(input: ByteBuf, out: ByteBuf[]): void {
    const max = this.maxFrameLength
    const strip = this.stripDelimiter
    const bytes = input.array
    const base = input.arrayOffset

    for (;;) {
      const start = input.readerIndex
      const readable = input.readableBytes
      if (readable === 0) return

      const from = start + Math.min(this.searched, readable)
      const lf = input.indexOf(10, from)
      if (lf === -1) {
        this.overflow(input)
        return
      }

      this.searched = 0
      const crlf = lf > start && bytes[base + lf - 1] === 13
      const frameLength = (crlf ? lf - 1 : lf) - start
      const delimiterLength = crlf ? 2 : 1
      if (frameLength > max) throw new DecoderError('Frame is too large')

      if (strip) {
        out.push(this.takeFrame(input, frameLength))
        input.skipBytes(delimiterLength)
      } else {
        out.push(this.takeFrame(input, frameLength + delimiterLength))
      }
    }
  }

  /**
   * Start of the earliest delimiter, or -1
   * @param input bytes to search
   * @param from where the search starts
   */
  private nearest(input: ByteBuf, from: number): number {
    const delimiters = this.delimiters
    const lead = this.lead
    let best = input.indexOf(this.matched, from)

    for (let rank = 0; rank < delimiters.length; rank++) {
      const delimiter = delimiters[rank]
      if (delimiter === undefined || rank === lead) continue

      const index = this.earlier(input, delimiter, from, best, rank < this.lead)
      if (index === -1) continue

      best = index
      this.matched = delimiter
      this.lead = rank
    }

    return best
  }

  /**
   * Start of a delimiter beating the best so far, or -1
   * @param input bytes to search
   * @param delimiter what to look for
   * @param from where the search starts
   * @param best where the best match starts, or -1
   * @param ties whether a tie counts
   */
  private earlier(
    input: ByteBuf,
    delimiter: Uint8Array,
    from: number,
    best: number,
    ties: boolean,
  ): number {
    if (best === -1) return input.indexOf(delimiter, from)

    const end = best + delimiter.length - (ties ? 0 : 1)
    return input.indexOf(delimiter, from, end)
  }

  /**
   * Notes how far the search got, refusing a frame that's already too long
   * @param input bytes with no delimiter yet
   */
  private overflow(input: ByteBuf): void {
    this.searched = input.readableBytes
    if (input.readableBytes - this.tail > this.maxFrameLength) {
      throw new DecoderError('Frame is too large')
    }

    this.markExhausted()
  }
}
