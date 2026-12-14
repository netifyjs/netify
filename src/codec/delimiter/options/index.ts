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
