import { DelimiterBasedFrameDecoder } from '../delimiter/decoder/index.ts'
import type { DecoderOptions } from '../decoder/options/index.ts'

/**
 * Settings for LineBasedFrameDecoder
 */
export type LineOptions = DecoderOptions & {
  /**
   * Lines longer than this are dropped
   */
  readonly maxLength: number

  /**
   * Leaves the CRLF or LF off, on by default
   */
  readonly stripDelimiter?: boolean
}

/**
 * Splits text into lines on CRLF or a bare LF
 * @class
 */
export class LineBasedFrameDecoder extends DelimiterBasedFrameDecoder {
  /**
   * Sets up a line splitter
   * @param options length cap and whether to keep line endings
   */
  public constructor(options: LineOptions) {
    super({
      ...options,
      /**
       * Line length cap
       */
      maxFrameLength: options.maxLength,
      /**
       * CRLF or LF
       */
      delimiters: DelimiterBasedFrameDecoder.lineDelimiter,
      /**
       * Strip the ending unless asked not to
       */
      stripDelimiter: options.stripDelimiter ?? true,
    })
  }
}
