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
   * Set after an overflow, until we've skipped to the next delimiter
   */
  private discarding: boolean

  /**
   * Tail bytes that might start a delimiter
   */
  private readonly tail: number

  /**
   * Delimiter that ended the last frame
   */
  private matched: Uint8Array

  /**
   * Its index in the list
   */
  private lead: number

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

    const reason = DelimiterBasedFrameDecoder.refusal(options, longest)
    if (reason !== null) throw new RangeError(reason)

    this.maxFrameLength = options.maxFrameLength
    this.delimiters = options.delimiters
    this.stripDelimiter = options.stripDelimiter ?? true
    this.discarding = false
    this.tail = longest - 1
    this.matched = options.delimiters[0] ?? Uint8Array.of(0)
    this.lead = 0
  }

  /**
   * Length of the longest delimiter
   * @param delimiters the ones to look for
   */
  private static longest(delimiters: readonly Uint8Array[]): number {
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
  private static refusal(
    options: DelimiterOptions,
    longest: number,
  ): string | null {
    if (!Number.isInteger(options.maxFrameLength)) {
      return 'Frame length is invalid'
    }

    if (options.maxFrameLength <= 0) return 'Frame length is invalid'
    if (options.delimiters.length === 0) return 'Delimiter is missing'
    if (
      options.delimiters.some((value: Uint8Array): boolean => !value.length)
    ) {
      return 'Delimiter is empty'
    }

    if (DelimiterBasedFrameDecoder.overlapping(options.delimiters)) {
      return 'Delimiters overlap'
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
    const index = this.nearest(input)
    if (index === -1) {
      this.overflow(input)
      return
    }

    const frameLength = index - input.readerIndex
    const delimiterLength = this.matched.length
    if (this.discarding) {
      this.discarding = false
      input.skipBytes(frameLength + delimiterLength)
      return
    }

    if (frameLength > this.maxFrameLength) {
      input.skipBytes(frameLength + delimiterLength)
      throw new DecoderError('Frame is too large')
    }

    if (this.stripDelimiter) {
      out.push(this.takeFrame(input, frameLength))
      input.skipBytes(delimiterLength)
    } else {
      out.push(this.takeFrame(input, frameLength + delimiterLength))
    }
  }

  /**
   * Start of the earliest delimiter, or -1
   * @param input bytes to search
   */
  private nearest(input: ByteBuf): number {
    const delimiters = this.delimiters
    const lead = this.lead
    let best = input.indexOf(this.matched)

    for (let rank = 0; rank < delimiters.length; rank++) {
      const delimiter = delimiters[rank]
      if (delimiter === undefined || rank === lead) continue

      const index = this.earlier(input, delimiter, best, rank < this.lead)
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
   * @param best where the best match starts, or -1
   * @param ties whether a tie counts
   */
  private earlier(
    input: ByteBuf,
    delimiter: Uint8Array,
    best: number,
    ties: boolean,
  ): number {
    if (best === -1) return input.indexOf(delimiter)

    const end = best + delimiter.length - (ties ? 0 : 1)
    return input.indexOf(delimiter, input.readerIndex, end)
  }

  /**
   * Skips an oversized frame
   * @param input bytes with no delimiter yet
   */
  private overflow(input: ByteBuf): void {
    const spare = input.readableBytes - this.tail
    if (this.discarding) {
      if (spare > 0) input.skipBytes(spare)
      return
    }

    if (spare <= this.maxFrameLength) return

    this.discarding = true
    input.skipBytes(spare)
    throw new DecoderError('Frame is too large')
  }
}
