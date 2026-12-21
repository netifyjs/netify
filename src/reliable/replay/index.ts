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
    const mask = this.size - 1
    const bits = this.bits
    if (number - this.newest >= this.size) {
      bits.fill(0)
    } else {
      for (let skipped = this.newest + 1; skipped < number; skipped++) {
        const slot = skipped & mask
        bits[slot >>> 5] = (bits[slot >>> 5] ?? 0) & ~(1 << (slot & 31))
      }
    }

    const slot = number & mask
    bits[slot >>> 5] = (bits[slot >>> 5] ?? 0) | (1 << (slot & 31))
    if (number > this.newest) this.newest = number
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
