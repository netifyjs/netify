import type { Endian } from '../../../buffer/index.ts'
import type { DecoderOptions } from '../../decoder/options/index.ts'
import type { LengthFieldLength } from '../width/index.ts'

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
