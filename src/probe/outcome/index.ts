/**
 * Outcome of one custom readiness check
 */
export type CheckOutcome = {
  /**
   * Check name from options
   */
  readonly name: string

  /**
   * Whether the check succeeded within its deadline
   */
  readonly passed: boolean
}
