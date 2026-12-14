import type { ByteBuf } from '../../bytes/index.ts'

/**
 * Reads fields packed by BitWriter, high bits first
 * @class
 */
export class BitReader {
  /**
   * Where packed bytes come from
   */
  private readonly buffer: ByteBuf

  /**
   * Bits loaded but not read yet, right aligned
   */
  private current: number

  /**
   * How many bits are loaded
   */
  private left: number

  /**
   * Reads from this buffer's reader index on
   * @param buffer packed bytes
   */
  public constructor(buffer: ByteBuf) {
    this.buffer = buffer
    this.current = 0
    this.left = 0
  }

  /**
   * Reads a field as an unsigned integer
   * @param bits how wide the field is, 1 to 32
   */
  public read(bits: number): number {
    if (!Number.isInteger(bits) || bits < 1 || bits > 32) {
      throw new RangeError('Bit width is invalid')
    }

    if (bits > 24) {
      const high = this.read(bits - 16)
      return high * 65536 + this.read(16)
    }

    while (this.left < bits) {
      this.current = ((this.current << 8) | this.buffer.readUint8()) >>> 0
      this.left += 8
    }

    this.left -= bits
    const value = (this.current >>> this.left) & ((1 << bits) - 1)
    this.current &= (1 << this.left) - 1
    return value
  }

  /**
   * Reads a single flag
   */
  public readBoolean(): boolean {
    return this.read(1) === 1
  }
}
