/**
 * Timeouts in ms, leave one out or set it to 0 to switch it off
 */
export type IdleOptions = {
  /**
   * Quiet time on the read side before it fires
   */
  readonly readerIdle?: number

  /**
   * Write idle time before firing
   */
  readonly writerIdle?: number

  /**
   * Fires after both sides are quiet this long
   */
  readonly allIdle?: number
}
