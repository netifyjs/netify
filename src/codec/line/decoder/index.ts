import { DelimiterBasedFrameDecoder } from '../../delimiter/decoder/index.ts'
import type { LineOptions } from '../options/index.ts'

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
