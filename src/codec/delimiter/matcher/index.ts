import type { ByteBuf } from '../../../buffer/index.ts'
import type { DecoderOptions } from '../../decoder/options/index.ts'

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
 * Checks delimiter sets and finds the earliest matching delimiter in a buffer
 * @class
 */
export class DelimiterMatcher {
  /**
   * Delimiters to look for
   */
  private readonly delimiters: readonly Uint8Array[]

  /**
   * Delimiter that ended the last frame
   */
  private matched: Uint8Array

  /**
   * Its index in the list
   */
  private lead: number

  /**
   * Sets up a matcher for the given delimiter list
   * @param delimiters delimiters to scan for
   */
  public constructor(delimiters: readonly Uint8Array[]) {
    this.delimiters = delimiters
    this.matched = delimiters[0] ?? Uint8Array.of(0)
    this.lead = 0
  }

  /**
   * Length in bytes of the most recently matched delimiter
   */
  public get matchedLength(): number {
    return this.matched.length
  }

  /**
   * Length of the longest delimiter
   * @param delimiters the ones to look for
   * @param lineDelimiter shared line preset
   * @param nulDelimiter shared NUL preset
   */
  public static longest(
    delimiters: readonly Uint8Array[],
    lineDelimiter: readonly Uint8Array[],
    nulDelimiter: readonly Uint8Array[],
  ): number {
    if (delimiters === lineDelimiter) return 2
    if (delimiters === nulDelimiter) return 1

    let longest = 0
    for (const delimiter of delimiters) {
      if (delimiter.length > longest) longest = delimiter.length
    }

    return longest
  }

  /**
   * What's wrong with the options, or null
   * @param options what the caller passed in
   * @param oversized whether max frame plus delimiter exceeds the cumulation cap
   * @param lineDelimiter shared line preset
   * @param nulDelimiter shared NUL preset
   */
  public static refusal(
    options: DelimiterOptions,
    oversized: boolean,
    lineDelimiter: readonly Uint8Array[],
    nulDelimiter: readonly Uint8Array[],
  ): string | null {
    if (!Number.isInteger(options.maxFrameLength)) {
      return 'Frame length is invalid'
    }

    if (options.maxFrameLength <= 0) return 'Frame length is invalid'
    if (options.delimiters.length === 0) return 'Delimiter is missing'
    if (
      options.delimiters !== lineDelimiter &&
      options.delimiters !== nulDelimiter
    ) {
      if (
        options.delimiters.some((value: Uint8Array): boolean => !value.length)
      ) {
        return 'Delimiter is empty'
      }

      if (
        options.delimiters.length > 1 &&
        DelimiterMatcher.overlapping(options.delimiters)
      ) {
        return 'Delimiters overlap'
      }
    }

    if (oversized) return 'Frame limit is above the buffer limit'

    return null
  }

  /**
   * Start of the earliest delimiter, or -1
   * @param input bytes to search
   * @param from where the search starts
   */
  public nearest(input: ByteBuf, from: number): number {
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
}
