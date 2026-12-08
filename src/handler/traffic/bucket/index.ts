/**
 * Spends bytes against a rate and says how long to wait
 * @class
 */
export class TokenBucket {
  /**
   * Bytes per second, 0 for no limit
   */
  public readonly limit: number

  /**
   * Bytes that can go now, negative in debt
   */
  private tokens: number

  /**
   * When tokens were last topped up
   */
  private at: number

  /**
   * Starts full
   * @param limit bytes per second
   */
  public constructor(limit: number) {
    if (!Number.isFinite(limit) || limit < 0) {
      throw new RangeError('Limit is invalid')
    }

    this.limit = limit
    this.tokens = limit
    this.at = performance.now()
  }

  /**
   * Spends bytes and returns how many milliseconds to wait first
   * @param bytes the size
   */
  public take(bytes: number): number {
    if (this.limit === 0 || bytes <= 0) return 0

    const now = performance.now()
    this.tokens = Math.min(
      this.limit,
      this.tokens + ((now - this.at) * this.limit) / 1000,
    )
    this.at = now
    this.tokens -= bytes

    return this.tokens >= 0 ? 0 : (-this.tokens * 1000) / this.limit
  }

  /**
   * Hands back bytes that were taken but never sent
   * @param bytes the size
   */
  public refund(bytes: number): void {
    if (this.limit === 0 || bytes <= 0) return

    this.tokens = Math.min(this.limit, this.tokens + bytes)
  }
}
