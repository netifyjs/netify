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

/**
 * Squeezes a float in a known range into a small integer and back
 * @class
 */
export class Quantizer {
  /**
   * Bottom of the range
   */
  private readonly min: number

  /**
   * Top of the range
   */
  private readonly max: number

  /**
   * Top step, 2 to the bits minus 1
   */
  private readonly steps: number

  /**
   * Size of one step
   */
  private readonly step: number

  /**
   * Bits each value takes
   */
  public readonly bits: number

  /**
   * Sets up the range, positions from -2048 to 2048 in 20 bits gives about 4 mm steps
   * @param options range and bit width
   */
  public constructor(options: QuantizerOptions) {
    const reason = Quantizer.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.min = options.min
    this.max = options.max
    this.bits = options.bits
    this.steps = 2 ** options.bits - 1
    this.step = (options.max - options.min) / this.steps
  }

  /**
   * Checks the range and width make sense
   * @param options range and bit width
   */
  private static refusal(options: QuantizerOptions): string | null {
    if (!(options.max > options.min)) return 'Range is empty'
    if (!Number.isFinite(options.max - options.min)) {
      return 'Range is not finite'
    }

    if (
      !Number.isInteger(options.bits) ||
      options.bits < 1 ||
      options.bits > 32
    ) {
      return 'Bit width is invalid'
    }

    return null
  }

  /**
   * Gap between two neighbouring values, the worst error is half of this
   */
  public get precision(): number {
    return this.step
  }

  /**
   * Float to integer step
   * @param value the float, clamped to the range
   */
  public encode(value: number): number {
    const index = Math.round((value - this.min) / this.step)
    if (index !== index) throw new RangeError('Value is not a number')

    return index < 0 ? 0 : index > this.steps ? this.steps : index
  }

  /**
   * Step back to a float
   * @param index what encode gave
   */
  public decode(index: number): number {
    const value = this.min + index * this.step

    return value < this.min ? this.min : value > this.max ? this.max : value
  }
}
