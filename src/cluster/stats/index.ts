/**
 * Counts since the cluster started
 */
export type ClusterStats = {
  /**
   * Worker processes running right now
   */
  readonly alive: number

  /**
   * Workers restarted after a crash
   */
  readonly restarts: number
}
