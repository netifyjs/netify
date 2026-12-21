/**
 * Slab that only moves forward, so slices of it never change
 * @class
 */
export class BumpSlab {
  /**
   * Bytes in each slab
   */
  public static readonly size: number = 32 * 1024

  /**
   * The one every channel shares
   */
  public static readonly shared: BumpSlab = new BumpSlab()

  /**
   * Slab in use
   */
  public bytes: Uint8Array

  /**
   * Bytes of it handed out
   */
  public used: number

  /**
   * Starts without a slab
   */
  public constructor() {
    this.bytes = new Uint8Array(0)
    this.used = 0
  }

  /**
   * Starts a new slab if this one can't fit the bytes
   * @param length bytes wanted
   */
  public ensure(length: number): void {
    if (this.used + length <= this.bytes.length) return

    this.bytes = Buffer.allocUnsafe(BumpSlab.size)
    this.used = 0
  }

  /**
   * Hands out the next bytes
   * @param length bytes wanted
   */
  public take(length: number): Uint8Array {
    this.ensure(length)

    const start = this.used
    this.used = start + length
    return this.bytes.subarray(start, this.used)
  }

  /**
   * Whether a run can grow where it is
   * @param slab slab the run is in
   * @param end where the run ends
   * @param length bytes to add
   */
  public continues(slab: Uint8Array, end: number, length: number): boolean {
    return (
      slab === this.bytes && end === this.used && end + length <= slab.length
    )
  }
}
