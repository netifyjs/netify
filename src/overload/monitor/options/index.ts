import type { OverloadSnapshot } from '../snapshot/index.ts'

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
