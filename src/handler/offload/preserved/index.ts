/**
 * Message held across asynchronous deferral and whether it needs release
 */
export type PreservedMessage = {
  /**
   * Message to deliver or pass to the pool
   */
  readonly value: unknown

  /**
   * Whether value holds an extra pooled reference
   */
  readonly retained: boolean
}
