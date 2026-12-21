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

/**
 * Tracks message handling latencies in a fixed-size circular ring
 * @class
 */
export class LatencyTracker {
  /**
   * Power-of-two capacity for the latency sample ring
   */
  private static readonly sampleCapacity: number = 1024

  /**
   * Bitmask for circular indexing into the sample ring
   */
  private static readonly sampleMask: number = LatencyTracker.sampleCapacity - 1

  /**
   * Circular ring of recent latency samples in microseconds
   */
  private readonly samples: Float64Array

  /**
   * Scratch buffer for sorting latency samples without allocating
   */
  private readonly sorted: Float64Array

  /**
   * Microseconds spent in later handlers since the last snapshot
   */
  private spent: number

  /**
   * Messages timed since the last snapshot
   */
  private timed: number

  /**
   * Slowest message since the last snapshot in microseconds
   */
  private slowest: number

  /**
   * Next write index in the circular sample ring
   */
  private sampleCursor: number

  /**
   * Valid samples stored in the circular ring
   */
  private sampleCount: number

  /**
   * Last computed latency percentiles in milliseconds
   */
  private lastPercentiles: readonly [number, number, number]

  /**
   * Allocates the sample and scratch buffers
   */
  public constructor() {
    this.samples = new Float64Array(LatencyTracker.sampleCapacity)
    this.sorted = new Float64Array(LatencyTracker.sampleCapacity)
    this.spent = 0
    this.timed = 0
    this.slowest = 0
    this.sampleCursor = 0
    this.sampleCount = 0
    this.lastPercentiles = [0, 0, 0]
  }

  /**
   * Adds one timed message
   * @param start time it began
   */
  public record(start: number): void {
    const micros = (performance.now() - start) * 1000

    this.spent += micros
    this.timed += 1
    if (micros > this.slowest) this.slowest = micros
    this.samples[this.sampleCursor] = micros
    this.sampleCursor = (this.sampleCursor + 1) & LatencyTracker.sampleMask
    if (this.sampleCount < LatencyTracker.sampleCapacity) {
      this.sampleCount += 1
    }
  }

  /**
   * Summarises the current window and resets counters
   */
  public snapshot(): LatencySummary {
    const [p50, p95, p99] = this.percentiles()
    const summary: LatencySummary = {
      average: this.timed > 0 ? this.spent / this.timed : 0,
      slowest: this.slowest,
      p50,
      p95,
      p99,
    }

    this.spent = 0
    this.timed = 0
    this.slowest = 0
    this.sampleCursor = 0
    this.sampleCount = 0
    this.lastPercentiles = [p50, p95, p99]
    return summary
  }

  /**
   * Current or most recent latency percentiles in milliseconds
   */
  public current(): readonly [number, number, number] {
    return this.sampleCount > 0 ? this.percentiles() : this.lastPercentiles
  }

  /**
   * Computes p50, p95 and p99 latencies in milliseconds from the sample ring
   */
  private percentiles(): readonly [number, number, number] {
    const count = this.sampleCount
    if (count === 0) return [0, 0, 0]

    for (let index = 0; index < count; index++) {
      this.sorted[index] = this.samples[index] ?? 0
    }

    const view = this.sorted.subarray(0, count)
    view.sort()
    const pick = (quantile: number): number => {
      const rank = Math.min(
        count - 1,
        Math.max(0, Math.ceil(count * quantile) - 1),
      )
      return (view[rank] ?? 0) / 1000
    }

    return [pick(0.5), pick(0.95), pick(0.99)]
  }
}
