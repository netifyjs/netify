import type { DecoderOptions } from '../../decoder/options/index.ts'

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
