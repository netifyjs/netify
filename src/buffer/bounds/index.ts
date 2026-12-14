/**
 * Range and constructor bounds checks for byte buffers
 * @class
 */
export class BufferBounds {
  /**
   * Shared singleton instance
   */
  public static readonly shared: BufferBounds = new BufferBounds()

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Throws if the constructor arguments do not fit
   * @param storage backing byte array
   * @param writerIndex readable byte count
   * @param maxCapacity growth cap
   * @param base start offset in storage
   * @param end end offset in storage
   */
  public check(
    storage: Uint8Array,
    writerIndex: number,
    maxCapacity: number,
    base: number,
    end: number,
  ): void {
    const size = end - base
    if (
      writerIndex === size &&
      (base | 0) === base &&
      (end | 0) === end &&
      base >= 0 &&
      size >= 0 &&
      end <= storage.length &&
      maxCapacity >= size &&
      (maxCapacity | 0) === maxCapacity
    ) {
      return
    }

    if (
      !Number.isInteger(base) ||
      !Number.isInteger(end) ||
      !Number.isInteger(maxCapacity) ||
      base < 0 ||
      end < base ||
      end > storage.length
    ) {
      throw new RangeError('Index is out of range')
    }

    const reason = this.refusal(writerIndex, 0, 0, size)
    if (reason !== null) throw new RangeError(reason)
    if (maxCapacity < size) throw new RangeError('Capacity is exceeded')
  }

  /**
   * Error text if the range is non-integral or out of bounds, or null
   * @param index start of the range
   * @param size length of the range
   * @param lower smallest allowed start
   * @param upper highest allowed end
   */
  public refusal(
    index: number,
    size: number,
    lower: number,
    upper: number,
  ): string | null {
    if (!Number.isInteger(index) || !Number.isInteger(size)) {
      return 'Index is not an integer'
    }

    if (size < 0) return 'Size is negative'
    if (index < lower || index + size > upper) return 'Index is out of range'

    return null
  }
}
