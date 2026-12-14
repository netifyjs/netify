/**
 * Counters for every channel the handler has seen
 */
export type MetricsSnapshot = {
  /**
   * Channels open now
   */
  readonly connections: number

  /**
   * Channels opened since the start
   */
  readonly opened: number

  /**
   * Channels closed since the start
   */
  readonly closed: number

  /**
   * Bytes read from sockets since the start
   */
  readonly bytesRead: number

  /**
   * Bytes sockets have taken since the start
   */
  readonly bytesWritten: number

  /**
   * Messages that reached the handler since the start
   */
  readonly messagesRead: number

  /**
   * Bytes queued for open sockets now
   */
  readonly pendingBytes: number

  /**
   * Milliseconds since the last snapshot
   */
  readonly elapsed: number

  /**
   * Bytes read per second since the last snapshot
   */
  readonly readRate: number

  /**
   * Bytes written per second since the last snapshot
   */
  readonly writeRate: number

  /**
   * Messages per second since the last snapshot
   */
  readonly messageRate: number

  /**
   * Average microseconds per message in later handlers since the last snapshot, 0 without timing
   */
  readonly averageTime: number

  /**
   * Slowest message in microseconds since the last snapshot, 0 without timing
   */
  readonly slowestTime: number

  /**
   * Median message latency in milliseconds since the last snapshot, 0 without timing
   */
  readonly latencyP50Ms: number

  /**
   * 95th percentile message latency in milliseconds since the last snapshot, 0 without timing
   */
  readonly latencyP95Ms: number

  /**
   * 99th percentile message latency in milliseconds since the last snapshot, 0 without timing
   */
  readonly latencyP99Ms: number
}
