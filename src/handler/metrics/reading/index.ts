/**
 * Counter values passed to the Prometheus formatter
 */
export type MetricsReading = {
  /**
   * Open connections right now
   */
  readonly connections: number

  /**
   * Total opened connections
   */
  readonly opened: number

  /**
   * Total closed connections
   */
  readonly closed: number

  /**
   * Total bytes read
   */
  readonly bytesRead: number

  /**
   * Total bytes written
   */
  readonly bytesWritten: number

  /**
   * Total messages read
   */
  readonly messagesRead: number

  /**
   * Outbound bytes queued now
   */
  readonly pendingBytes: number

  /**
   * Latency percentiles in milliseconds, or null
   */
  readonly percentiles: readonly [number, number, number] | null
}
