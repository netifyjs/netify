/**
 * A write waiting for its turn
 */
export type HeldWrite = {
  /**
   * What to send
   */
  readonly message: unknown

  /**
   * Raw bytes taken from the rate bucket
   */
  readonly size: number

  /**
   * Pending bytes accounted toward heldBytes, at least 1
   */
  readonly accounted: number

  /**
   * Release time from performance.now()
   */
  readonly due: number
}
