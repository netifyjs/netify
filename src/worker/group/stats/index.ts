/**
 * Counts since the group started
 */
export type WorkerGroupStats = {
  /**
   * Threads running right now
   */
  readonly alive: number

  /**
   * Threads restarted after a crash
   */
  readonly restarts: number
}
