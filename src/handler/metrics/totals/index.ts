/**
 * Totals kept between snapshots
 */
export type MetricsTotals = {
  /**
   * Time the snapshot was taken
   */
  at: number

  /**
   * Bytes read
   */
  bytesRead: number

  /**
   * Bytes written
   */
  bytesWritten: number

  /**
   * Messages read
   */
  messagesRead: number
}
