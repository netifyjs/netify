import type { Endian } from '../../../buffer/index.ts'
import type { LengthFieldLength } from '../../length/width/index.ts'

/**
 * Settings for LengthFieldPrepender
 */
export type PrependerOptions = {
  /**
   * How many bytes the length takes up
   */
  readonly lengthFieldLength: LengthFieldLength

  /**
   * Added to the body length before it's written
   */
  readonly lengthAdjustment?: number

  /**
   * Counts the length field's own bytes in the length too
   */
  readonly lengthIncludesLengthFieldLength?: boolean

  /**
   * Big endian unless told otherwise
   */
  readonly endian?: Endian
}
