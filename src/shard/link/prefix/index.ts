/**
 * Writes the four byte length in front of a frame
 * @class
 */
export class LengthPrefix {
  /**
   * The one everybody uses
   */
  public static readonly shared: LengthPrefix = new LengthPrefix()

  /**
   * Bytes a length takes
   */
  public readonly size: number

  /**
   * Fixes the length at four bytes
   */
  private constructor() {
    this.size = 4
  }

  /**
   * Writes a frame's length
   * @param target where it goes
   * @param offset where in there it starts
   * @param length bytes in the frame
   */
  public put(target: Uint8Array, offset: number, length: number): void {
    target[offset] = length >>> 24
    target[offset + 1] = (length >>> 16) & 0xff
    target[offset + 2] = (length >>> 8) & 0xff
    target[offset + 3] = length & 0xff
  }
}
