/**
 * Counts since the pool started
 */
export type WorkerPoolStats = {
  /**
   * Jobs a thread is working on
   */
  readonly running: number

  /**
   * Jobs still waiting for a thread
   */
  readonly queued: number

  /**
   * Jobs that succeeded
   */
  readonly completed: number

  /**
   * Jobs that failed
   */
  readonly failed: number

  /**
   * Threads replaced after a crash
   */
  readonly restarts: number
}
