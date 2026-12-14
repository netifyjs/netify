/**
 * Timing summary for one snapshot window
 */
export type LatencySummary = {
  /**
   * Average microseconds per timed message
   */
  readonly average: number

  /**
   * Slowest timed message in microseconds
   */
  readonly slowest: number

  /**
   * Median latency in milliseconds
   */
  readonly p50: number

  /**
   * 95th percentile latency in milliseconds
   */
  readonly p95: number

  /**
   * 99th percentile latency in milliseconds
   */
  readonly p99: number
}
