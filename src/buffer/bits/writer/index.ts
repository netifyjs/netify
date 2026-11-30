import type { ByteBuf } from '../../index.ts'

/**
 * Packs fields of any width from 1 to 32 bits into a buffer, high bits first
 * @class
 */
export class BitWriter {
  /**
   * Where finished bytes go
   */
  private readonly buffer: ByteBuf

  /**
   * Bits waiting to fill a byte
   */
  private pending: number

  /**
   * How many of those bits there are, always under 8 between calls
   */
  private count: number

  /**
   * Writes into this buffer from its current writer index
   * @param buffer where packed bytes go
   */
  public constructor(buffer: ByteBuf) {
    this.buffer = buffer
    this.pending = 0
    this.count = 0
  }

  /**
   * Adds a field, only the low bits of the value are kept
   * @param value the field, as an unsigned integer
   * @param bits how wide the field is, 1 to 32
   */
  public write(value: number, bits: number): this {
    if (!Number.isInteger(bits) || bits < 1 || bits > 32) {
      throw new RangeError('Bit width is invalid')
    }

    if (bits > 24) {
      this.write(Math.floor(value / 65536), bits - 16)
      return this.write(value & 0xffff, 16)
    }

    this.pending = (this.pending << bits) | (value & ((1 << bits) - 1))
    this.count += bits
    while (this.count >= 8) {
      this.count -= 8
      this.buffer.writeUint8((this.pending >>> this.count) & 0xff)
    }

    this.pending &= (1 << this.count) - 1
    return this
  }

  /**
   * Writes a single flag
   * @param flag true for 1, false for 0
   */
  public writeBoolean(flag: boolean): this {
    return this.write(flag ? 1 : 0, 1)
  }

  /**
   * Pads the last byte with zeros and writes it, call once you're done
   */
  public finish(): ByteBuf {
    if (this.count > 0) {
      this.buffer.writeUint8((this.pending << (8 - this.count)) & 0xff)
      this.pending = 0
      this.count = 0
    }

    return this.buffer
  }
}
