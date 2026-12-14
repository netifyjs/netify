/**
 * Caps on what a lane holds
 */
export type LaneLimits = {
  /**
   * Ids that can be in flight or held at once
   */
  readonly window: number

  /**
   * Biggest message after joining fragments
   */
  readonly maxMessageSize: number

  /**
   * Most bytes of unfinished messages
   */
  readonly maxHeldBytes: number
}
