/**
 * Remembers which of the latest packet numbers were seen
 * @class
 */
export class ReplayWindow {
  /**
   * How many numbers it looks back over, a power of two
   */
  public readonly size: number

  /**
   * Highest number seen, or -1
   */
  public newest: number

  /**
   * One bit per number
   */
  private readonly bits: Uint32Array

  /**
   * @param size how far back to look, a power of two
   */
  public constructor(size: number) {
    this.size = size
    this.newest = -1
    this.bits = new Uint32Array(size >>> 5)
  }

  /**
   * Whether a number was seen or is too old to tell
   * @param number the packet's number
   */
  public refuses(number: number): boolean {
    const behind = this.newest - number
    if (behind < 0) return false

    return behind >= this.size || this.marked(number)
  }

  /**
   * Whether a number still in reach was seen
   * @param number the packet's number
   */
  public contains(number: number): boolean {
    const behind = this.newest - number

    return behind >= 0 && behind < this.size && this.marked(number)
  }

  /**
   * Marks a number as seen
   * @param number one it doesn't refuse
   */
  public add(number: number): void {
    const ahead = number - this.newest
    if (ahead > 1) this.skip(number, ahead)
    if (ahead > 0) this.newest = number

    const slot = number & (this.size - 1)
    const word = slot >>> 5
    this.bits[word] = (this.bits[word] ?? 0) | (1 << (slot & 31))
  }

  /**
   * Clears the numbers a jump passed over
   * @param number the number jumped to
   * @param ahead how far the jump was
   */
  private skip(number: number, ahead: number): void {
    const bits = this.bits
    if (ahead >= this.size) {
      bits.fill(0)
      return
    }

    const mask = this.size - 1
    for (let skipped = number - ahead + 1; skipped < number; skipped++) {
      const slot = skipped & mask
      bits[slot >>> 5] = (bits[slot >>> 5] ?? 0) & ~(1 << (slot & 31))
    }
  }

  /**
   * Whether a number's bit is set
   * @param number the packet's number
   */
  private marked(number: number): boolean {
    const slot = number & (this.size - 1)

    return ((this.bits[slot >>> 5] ?? 0) & (1 << (slot & 31))) !== 0
  }
}
