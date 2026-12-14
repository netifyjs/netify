/**
 * LEB128 varint sizing, encoding and zigzag helpers
 * @class
 */
export class BufferVarint {
  /**
   * Shared singleton instance
   */
  public static readonly shared: BufferVarint = new BufferVarint()

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Bytes a varint takes for this value
   * @param value non-negative safe integer
   */
  public size(value: number): number {
    if (value < 0x80) return 1
    if (value < 0x4000) return 2
    if (value < 0x200000) return 3
    if (value < 0x10000000) return 4

    let size = 4
    for (
      let rest = Math.floor(value / 0x10000000);
      rest > 0;
      rest = Math.floor(rest / 0x80)
    ) {
      size += 1
    }

    return size
  }

  /**
   * Writes a non-negative safe integer into storage and returns the next offset
   * @param storage backing byte array
   * @param start offset to write at
   * @param value non-negative safe integer
   */
  public write(storage: Uint8Array, start: number, value: number): number {
    let index = start
    let rest = value
    while (rest >= 0x80000000) {
      storage[index++] = (rest % 0x80) | 0x80
      rest = Math.floor(rest / 0x80)
    }

    while (rest >= 0x80) {
      storage[index++] = (rest & 0x7f) | 0x80
      rest >>>= 7
    }

    storage[index++] = rest
    return index
  }

  /**
   * Zigzag encodes a signed integer in range into a non-negative integer
   * @param value signed integer in range
   */
  public zigzag(value: number): number {
    if (!Number.isInteger(value) || value < -(2 ** 52) || value >= 2 ** 52) {
      throw new RangeError('Value is out of range')
    }

    return value >= 0 ? value * 2 : -value * 2 - 1
  }

  /**
   * Decodes a zigzag-encoded non-negative integer back to signed
   * @param zigzag unsigned encoded integer
   */
  public unzigzag(zigzag: number): number {
    return zigzag % 2 === 0 ? zigzag / 2 : -(zigzag + 1) / 2
  }
}
