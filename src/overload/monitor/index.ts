import { Runtime } from '../../runtime/index.ts'
import type { RuntimeTimeout } from '../../runtime/types/index.ts'

/**
 * Snapshot of the event loop monitor state
 */
export type OverloadSnapshot = {
  /**
   * Whether the monitor is currently tripped
   */
  readonly overloaded: boolean

  /**
   * Smoothed event loop lag in milliseconds
   */
  readonly lagMs: number

  /**
   * Peak observed lag in milliseconds since start or resetPeak
   */
  readonly maxLagMs: number

  /**
   * Latest sampled heap usage in bytes
   */
  readonly heapBytes: number

  /**
   * Total samples recorded so far
   */
  readonly samples: number

  /**
   * Number of times overload has tripped
   */
  readonly trips: number
}

/**
 * Settings for event loop lag and heap monitoring
 */
export type EventLoopMonitorOptions = {
  /**
   * Milliseconds between lag samples, 50 by default
   */
  readonly interval?: number

  /**
   * Smoothed lag threshold in milliseconds that trips overload, 100 by default
   */
  readonly maxLagMs?: number

  /**
   * Smoothed lag ceiling in milliseconds required to recover, half of maxLagMs by default
   */
  readonly recoverLagMs?: number

  /**
   * Heap usage cap in bytes that trips overload, 0 to disable
   */
  readonly maxHeapBytes?: number

  /**
   * Heap usage ceiling in bytes required to recover, 85% of maxHeapBytes by default
   */
  readonly recoverHeapBytes?: number

  /**
   * Consecutive healthy samples needed to clear overload, 2 by default
   */
  readonly recoverSamples?: number

  /**
   * EWMA smoothing factor between 0 exclusive and 1 inclusive, 0.3 by default
   */
  readonly smoothing?: number

  /**
   * Receives overload state transitions
   */
  readonly onChange?: (overloaded: boolean, snapshot: OverloadSnapshot) => void
}

/**
 * Tracks event loop lag and optional heap pressure with hysteresis
 * @class
 */
export class EventLoopMonitor {
  /**
   * Default sampling period in milliseconds
   */
  public static readonly defaultInterval: number = 50

  /**
   * Default smoothed lag threshold in milliseconds
   */
  public static readonly defaultMaxLagMs: number = 100

  /**
   * Default consecutive healthy samples required to recover
   */
  public static readonly defaultRecoverSamples: number = 2

  /**
   * Default EWMA smoothing factor
   */
  public static readonly defaultSmoothing: number = 0.3

  /**
   * Admission callback returning false while overloaded
   */
  public readonly admit: (address: string) => boolean

  /**
   * Milliseconds between samples
   */
  private readonly interval: number

  /**
   * Smoothed lag threshold in milliseconds
   */
  private readonly maxLagThresholdMs: number

  /**
   * Smoothed lag ceiling in milliseconds for recovery
   */
  private readonly recoverLagMs: number

  /**
   * Heap byte cap, or 0 for disabled
   */
  private readonly maxHeapBytes: number

  /**
   * Heap byte ceiling for recovery
   */
  private readonly recoverHeapBytes: number

  /**
   * Consecutive healthy samples needed to recover
   */
  private readonly recoverSamples: number

  /**
   * EWMA smoothing weight applied to each new sample
   */
  private readonly smoothing: number

  /**
   * State change callback, or null
   */
  private readonly onChange:
    ((overloaded: boolean, snapshot: OverloadSnapshot) => void) | null

  /**
   * Bound timer callback for self-rescheduling samples
   */
  private readonly onTick: () => void

  /**
   * Active sample timer, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Monotonic timestamp in nanoseconds of the pending timer schedule
   */
  private scheduledAtNs: number

  /**
   * Whether periodic sampling is active
   */
  private running: boolean

  /**
   * Whether overload is currently tripped
   */
  private overloaded: boolean

  /**
   * Smoothed lag in milliseconds
   */
  private smoothedLagMs: number

  /**
   * Highest observed sample lag in milliseconds
   */
  private peakLagMs: number

  /**
   * Most recently recorded heap usage in bytes, or null
   */
  private lastHeapBytes: number | null

  /**
   * Total samples processed
   */
  private sampleCount: number

  /**
   * Number of trips into overload
   */
  private tripCount: number

  /**
   * Consecutive healthy samples observed while overloaded
   */
  private healthyStreak: number

  /**
   * Sets up a stopped monitor with validated thresholds
   * @param options sampling interval, thresholds and callbacks
   */
  public constructor(options: EventLoopMonitorOptions = {}) {
    const reason = EventLoopMonitor.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const maxLagMs = options.maxLagMs ?? EventLoopMonitor.defaultMaxLagMs
    const maxHeapBytes = options.maxHeapBytes ?? 0

    this.interval = options.interval ?? EventLoopMonitor.defaultInterval
    this.maxLagThresholdMs = maxLagMs
    this.recoverLagMs = options.recoverLagMs ?? maxLagMs * 0.5
    this.maxHeapBytes = maxHeapBytes
    this.recoverHeapBytes =
      options.recoverHeapBytes ?? Math.floor(maxHeapBytes * 0.85)
    this.recoverSamples =
      options.recoverSamples ?? EventLoopMonitor.defaultRecoverSamples
    this.smoothing = options.smoothing ?? EventLoopMonitor.defaultSmoothing
    this.onChange = options.onChange ?? null
    this.timer = null
    this.scheduledAtNs = 0
    this.running = false
    this.overloaded = false
    this.smoothedLagMs = 0
    this.peakLagMs = 0
    this.lastHeapBytes = null
    this.sampleCount = 0
    this.tripCount = 0
    this.healthyStreak = 0
    this.admit = (): boolean => !this.overloaded
    this.onTick = (): void => {
      this.tick()
    }
  }

  /**
   * Builds a monitor and starts sampling immediately
   * @param options sampling interval, thresholds and callbacks
   */
  public static start(options: EventLoopMonitorOptions = {}): EventLoopMonitor {
    return new EventLoopMonitor(options).start()
  }

  /**
   * Whether the monitor is currently overloaded
   */
  public get isOverloaded(): boolean {
    return this.overloaded
  }

  /**
   * Whether periodic sampling is active
   */
  public get isRunning(): boolean {
    return this.running
  }

  /**
   * Current smoothed lag in milliseconds
   */
  public get lagMs(): number {
    return this.smoothedLagMs
  }

  /**
   * Starts periodic sampling if not already running
   */
  public start(): this {
    if (this.running) return this

    this.running = true
    this.schedule()
    return this
  }

  /**
   * Stops periodic sampling and clears any pending timer
   */
  public stop(): void {
    if (!this.running) return

    this.running = false
    if (this.timer !== null) {
      clearTimeout(this.timer)
      this.timer = null
    }
  }

  /**
   * Resets the peak lag counter to zero
   */
  public resetPeak(): void {
    this.peakLagMs = 0
  }

  /**
   * Current metrics snapshot
   */
  public snapshot(): OverloadSnapshot {
    return {
      overloaded: this.overloaded,
      lagMs: this.smoothedLagMs,
      maxLagMs: this.peakLagMs,
      heapBytes: this.lastHeapBytes ?? process.memoryUsage().heapUsed,
      samples: this.sampleCount,
      trips: this.tripCount,
    }
  }

  /**
   * Feeds a lag and optional heap reading into the EWMA and hysteresis state
   * @param lagMs measured event loop lag in milliseconds
   * @param heapBytes heap usage reading in bytes
   */
  public recordSample(lagMs: number, heapBytes?: number): void {
    if (!Number.isFinite(lagMs) || lagMs < 0) {
      throw new RangeError('Lag is invalid')
    }

    if (
      heapBytes !== undefined &&
      (!Number.isFinite(heapBytes) || heapBytes < 0)
    ) {
      throw new RangeError('Heap bytes is invalid')
    }

    if (this.sampleCount === 0) {
      this.smoothedLagMs = lagMs
    } else {
      this.smoothedLagMs =
        this.smoothing * lagMs + (1 - this.smoothing) * this.smoothedLagMs
    }

    this.sampleCount += 1
    if (lagMs > this.peakLagMs) this.peakLagMs = lagMs

    if (heapBytes !== undefined) {
      this.lastHeapBytes = heapBytes
    } else if (this.maxHeapBytes > 0) {
      this.lastHeapBytes = process.memoryUsage().heapUsed
    }

    const measuredHeap = this.lastHeapBytes ?? 0
    if (!this.overloaded) {
      const lagExceeded = this.smoothedLagMs >= this.maxLagThresholdMs
      const heapExceeded =
        this.maxHeapBytes > 0 && measuredHeap >= this.maxHeapBytes
      if (!lagExceeded && !heapExceeded) return

      this.overloaded = true
      this.healthyStreak = 0
      this.tripCount += 1
      this.notify()
      return
    }

    const lagHealthy = this.smoothedLagMs <= this.recoverLagMs
    const heapHealthy =
      this.maxHeapBytes === 0 || measuredHeap <= this.recoverHeapBytes
    if (!lagHealthy || !heapHealthy) {
      this.healthyStreak = 0
      return
    }

    this.healthyStreak += 1
    if (this.healthyStreak < this.recoverSamples) return

    this.overloaded = false
    this.healthyStreak = 0
    this.notify()
  }

  /**
   * Schedules the next unreffed sample timer
   */
  private schedule(): void {
    this.scheduledAtNs = Runtime.current.nanoseconds()
    const timer = setTimeout(this.onTick, this.interval)
    timer.unref()
    this.timer = timer
  }

  /**
   * Measures drift since scheduling, records a sample and reschedules
   */
  private tick(): void {
    this.timer = null
    if (!this.running) return

    const elapsedMs =
      (Runtime.current.nanoseconds() - this.scheduledAtNs) / 1_000_000
    const lag = Math.max(0, elapsedMs - this.interval)

    this.recordSample(lag)
    if (this.isStillRunning() && !this.hasTimer()) this.schedule()
  }

  /**
   * Fresh running check across callbacks that might call stop
   */
  private isStillRunning(): boolean {
    return this.running
  }

  /**
   * Fresh timer check across callbacks that might restart sampling
   */
  private hasTimer(): boolean {
    return this.timer !== null
  }

  /**
   * Runs onChange and ignores callback errors
   */
  private notify(): void {
    if (this.onChange === null) return

    try {
      this.onChange(this.overloaded, this.snapshot())
    } catch {
      return
    }
  }

  /**
   * Reason the options are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: EventLoopMonitorOptions): string | null {
    const interval = options.interval ?? EventLoopMonitor.defaultInterval
    if (!Number.isFinite(interval) || interval < 5) {
      return 'Interval is invalid'
    }

    const maxLagMs = options.maxLagMs ?? EventLoopMonitor.defaultMaxLagMs
    if (!Number.isFinite(maxLagMs) || maxLagMs <= 0) {
      return 'Max lag is invalid'
    }

    const recoverLagMs = options.recoverLagMs ?? maxLagMs * 0.5
    if (
      !Number.isFinite(recoverLagMs) ||
      recoverLagMs < 0 ||
      recoverLagMs > maxLagMs
    ) {
      return 'Recover lag is invalid'
    }

    const maxHeapBytes = options.maxHeapBytes ?? 0
    if (!Number.isFinite(maxHeapBytes) || maxHeapBytes < 0) {
      return 'Max heap bytes is invalid'
    }

    const recoverHeapBytes =
      options.recoverHeapBytes ?? Math.floor(maxHeapBytes * 0.85)
    if (
      !Number.isFinite(recoverHeapBytes) ||
      recoverHeapBytes < 0 ||
      (maxHeapBytes > 0 && recoverHeapBytes > maxHeapBytes)
    ) {
      return 'Recover heap bytes is invalid'
    }

    const recoverSamples =
      options.recoverSamples ?? EventLoopMonitor.defaultRecoverSamples
    if (!Number.isInteger(recoverSamples) || recoverSamples < 1) {
      return 'Recover samples is invalid'
    }

    const smoothing = options.smoothing ?? EventLoopMonitor.defaultSmoothing
    if (!Number.isFinite(smoothing) || smoothing <= 0 || smoothing > 1) {
      return 'Smoothing is invalid'
    }

    return null
  }
}
