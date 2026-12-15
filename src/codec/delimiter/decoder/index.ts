import type { ByteBuf } from '../../../buffer/index.ts'
import { BufferSearch } from '../../../buffer/search/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { ByteToMessageDecoder } from '../../decoder/base/index.ts'
import { DecoderError } from '../../error/index.ts'
import { DelimiterMatcher } from '../matcher/index.ts'
import type { DelimiterOptions } from '../options/index.ts'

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
   * General multi-delimiter matcher
   */
  private readonly matcher: DelimiterMatcher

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
    const longest = DelimiterMatcher.longest(
      options.delimiters,
      DelimiterBasedFrameDecoder.lineDelimiter,
      DelimiterBasedFrameDecoder.nulDelimiter,
    )
    super(
      ByteToMessageDecoder.sized<DelimiterOptions>(
        options,
        options.maxFrameLength + longest,
      ),
    )

    const reason = this.refusal(options, longest)
    if (reason !== null) throw new RangeError(reason)

    this.maxFrameLength = options.maxFrameLength
    this.matcher = new DelimiterMatcher(options.delimiters)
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
    this.searched = 0
    this.spare = null
  }

  /**
   * What's wrong with the options, or null
   * @param options what the caller passed in
   * @param longest length of the longest delimiter
   */
  private refusal(options: DelimiterOptions, longest: number): string | null {
    return DelimiterMatcher.refusal(
      options,
      ByteToMessageDecoder.oversized(options, options.maxFrameLength + longest),
      DelimiterBasedFrameDecoder.lineDelimiter,
      DelimiterBasedFrameDecoder.nulDelimiter,
    )
  }

  /**
   * Pulls out the frame before the nearest delimiter
   * @param context pipeline slot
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
      const index = this.matcher.nearest(input, from)
      if (index === -1) {
        this.overflow(input)
        return
      }

      this.searched = 0

      const frameLength = index - input.readerIndex
      const delimiterLength = this.matcher.matchedLength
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
    const base = input.arrayOffset
    const end = input.writerIndex
    const absLimit = base + end
    const version = this.cumulationVersion

    let at = input.readerIndex
    let searched = this.searched
    let frame = this.spare
    this.spare = null

    while (at < end) {
      const readable = end - at
      const from = at + (searched < readable ? searched : readable)
      const absIndex = BufferSearch.shared.byte(
        bytes,
        byte,
        base + from,
        absLimit,
      )
      if (absIndex === -1) {
        this.searched = readable
        this.park(frame)
        if (readable > max) {
          throw new DecoderError('Frame is too large')
        }

        this.markExhausted()
        return
      }

      if (searched !== 0) {
        searched = 0
        this.searched = 0
      }

      const index = absIndex - base
      const frameLength = index - at
      if (frameLength > max) {
        this.park(frame)
        throw new DecoderError('Frame is too large')
      }

      const sliceLength = strip ? frameLength : frameLength + 1
      const next = index + 1
      input.setReaderIndexUnchecked(next)

      const slice = frame ?? this.createPooledFrame(sliceLength)
      frame = null
      slice.rebindSlice(bytes, base + at, sliceLength)
      context.fireChannelRead(slice)
      if (slice.releaseInline()) frame = slice
      else this.detachTail(bytes)

      at = next
      if (this.isRemoved || this.hasCumulationChanged(version)) {
        this.park(frame)
        return
      }

      if (at < end && channel.isReadPaused && channel.isActive) {
        this.park(frame)
        return
      }
    }

    this.searched = searched
    this.park(frame)
    this.markExhausted()
  }

  /**
   * Delivers every complete CRLF or LF line through one reused wrapper
   * @param context pipeline slot
   * @param input bytes gathered so far
   */
  private decodeLinesDirect(context: HandlerContext, input: ByteBuf): void {
    const max = this.maxFrameLength
    const strip = this.stripDelimiter
    const tail = this.tail
    const channel = context.channel
    const bytes = input.array
    const base = input.arrayOffset
    const end = input.writerIndex
    const absLimit = base + end
    const version = this.cumulationVersion

    let at = input.readerIndex
    let searched = this.searched
    let frame = this.spare
    this.spare = null

    while (at < end) {
      const readable = end - at
      const from = at + (searched < readable ? searched : readable)
      const absLf = BufferSearch.shared.byte(bytes, 10, base + from, absLimit)
      if (absLf === -1) {
        this.searched = readable
        this.park(frame)
        if (readable - tail > max) {
          throw new DecoderError('Frame is too large')
        }

        this.markExhausted()
        return
      }

      if (searched !== 0) {
        searched = 0
        this.searched = 0
      }

      const lf = absLf - base
      const crlf = lf > at && bytes[absLf - 1] === 13
      const frameLength = (crlf ? lf - 1 : lf) - at
      const delimiterLength = crlf ? 2 : 1
      if (frameLength > max) {
        this.park(frame)
        throw new DecoderError('Frame is too large')
      }

      const sliceLength = strip ? frameLength : frameLength + delimiterLength
      const next = lf + 1
      input.setReaderIndexUnchecked(next)

      const slice = frame ?? this.createPooledFrame(sliceLength)
      frame = null
      slice.rebindSlice(bytes, base + at, sliceLength)
      context.fireChannelRead(slice)
      if (slice.releaseInline()) frame = slice
      else this.detachTail(bytes)

      at = next
      if (this.isRemoved || this.hasCumulationChanged(version)) {
        this.park(frame)
        return
      }

      if (at < end && channel.isReadPaused && channel.isActive) {
        this.park(frame)
        return
      }
    }

    this.searched = searched
    this.park(frame)
    this.markExhausted()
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
