/**
 * The range and resolution of a quantised value
 */
export type QuantizerOptions = {
  /**
   * Smallest value, anything below is clamped up to it
   */
  readonly min: number

  /**
   * Largest value, anything above is clamped down to it
   */
  readonly max: number

  /**
   * Bits to spend on it, 1 to 32
   */
  readonly bits: number
}
