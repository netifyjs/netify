import type { Channel } from '../../../channel/index.ts'
import { RingQueue } from '../../../buffer/queue/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'

/**
 * Queued caller waiting for a channel
 */
export type PoolWaiter = {
  /**
   * Resolves with a channel or rejects on failure
   */
  readonly deferred: PromiseWithResolvers<Channel>

  /**
   * Monotonic expiry timestamp in milliseconds, or Infinity
   */
  readonly deadline: number

  /**
   * Optional cancellation signal, or null
   */
  readonly signal: AbortSignal | null

  /**
   * Attached abort listener, or null
   */
  onAbort: (() => void) | null

  /**
   * Whether the waiter has already settled
   */
  settled: boolean
}

/**
 * Bounded FIFO queue of pending acquire waiters with shared timeout handling
 * @class
 */
export class PoolWaiterQueue {
  /**
   * Queued waiters in arrival order
   */
  private readonly entries: RingQueue<PoolWaiter>

  /**
   * Maximum queued waiters, or 0 for unlimited
   */
  private readonly maxWaiters: number

  /**
   * Invoked whenever a queued waiter times out
   */
  private readonly onTimeout: () => void

  /**
   * Bound sweeper callback
   */
  private readonly onSweep: () => void

  /**
   * Shared timer for waiter acquire timeouts, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Monotonic timestamp the waiter timer is set for
   */
  private timerAt: number

  /**
   * Live unsettled waiters in the queue
   */
  private activeCount: number

  /**
   * Whether the queue has stopped sweeping
   */
  private closed: boolean

  /**
   * Builds a waiter queue with an optional capacity limit
   * @param maxWaiters maximum active waiters, or 0 for unlimited
   * @param onTimeout callback invoked on each waiter timeout
   */
  public constructor(maxWaiters: number, onTimeout: () => void) {
    this.entries = new RingQueue<PoolWaiter>()
    this.maxWaiters = maxWaiters
    this.onTimeout = onTimeout
    this.timer = null
    this.timerAt = Number.POSITIVE_INFINITY
    this.activeCount = 0
    this.closed = false
    this.onSweep = (): void => {
      this.sweep()
    }
  }

  /**
   * Underlying ring buffer length including unsettled tombstones
   */
  public get length(): number {
    return this.entries.length
  }

  /**
   * Count of live unsettled waiters
   */
  public get active(): number {
    return this.activeCount
  }

  /**
   * Whether the queue has reached its waiter cap
   */
  public get isFull(): boolean {
    return this.maxWaiters > 0 && this.activeCount >= this.maxWaiters
  }

  /**
   * Adds a caller to the queue with optional timeout and abort signal
   * @param timeout milliseconds allowed before timeout, or 0
   * @param signal optional caller abort signal
   */
  public enqueue(
    timeout: number,
    signal: AbortSignal | undefined,
  ): Promise<Channel> {
    const deferred = Promise.withResolvers<Channel>()
    const deadline =
      timeout > 0 ? performance.now() + timeout : Number.POSITIVE_INFINITY
    const waiter: PoolWaiter = {
      deferred,
      deadline,
      signal: signal ?? null,
      onAbort: null,
      settled: false,
    }

    if (signal !== undefined) {
      const onAbort = (): void => {
        if (!this.settle(waiter)) return

        deferred.reject(new Error('Acquire aborted', { cause: signal.reason }))
      }
      waiter.onAbort = onAbort
      signal.addEventListener('abort', onAbort, {
        /**
         * Fires at most once
         */
        once: true,
      })
    }

    this.entries.push(waiter)
    this.activeCount += 1
    if (deadline !== Number.POSITIVE_INFINITY) {
      this.ensureTimer(deadline)
    }

    return deferred.promise
  }

  /**
   * Shifts the next unsettled waiter and detaches its abort hook, or null
   */
  public take(): PoolWaiter | null {
    while (this.entries.length > 0) {
      const waiter = this.entries.shift()
      if (waiter === undefined) return null
      if (!this.settle(waiter)) continue

      return waiter
    }

    return null
  }

  /**
   * Rejects every pending waiter with the supplied error
   * @param error failure delivered to waiters
   */
  public rejectAll(error: Error): void {
    while (this.entries.length > 0) {
      const waiter = this.entries.shift()
      if (waiter === undefined) break
      if (!this.settle(waiter, false)) continue

      waiter.deferred.reject(error)
    }
  }

  /**
   * Stops the shared timeout sweeper
   */
  public stop(): void {
    this.closed = true
    if (this.timer !== null) {
      clearTimeout(this.timer)
      this.timer = null
      this.timerAt = Number.POSITIVE_INFINITY
    }
  }

  /**
   * Marks a waiter settled and cleans up its abort listener
   * @param waiter queued waiter entry
   * @param compact whether to strip settled tombstones from the queue
   */
  private settle(waiter: PoolWaiter, compact = true): boolean {
    if (waiter.settled) return false

    waiter.settled = true
    this.activeCount -= 1
    if (waiter.signal !== null && waiter.onAbort !== null) {
      waiter.signal.removeEventListener('abort', waiter.onAbort)
      waiter.onAbort = null
    }

    if (this.activeCount === 0 && this.timer !== null) {
      clearTimeout(this.timer)
      this.timer = null
      this.timerAt = Number.POSITIVE_INFINITY
    }

    if (compact && this.entries.length > this.activeCount * 2 + 16) {
      this.compact()
    }

    return true
  }

  /**
   * Strips settled tombstones from the waiter queue
   */
  private compact(): void {
    const count = this.entries.length
    for (let index = 0; index < count; index++) {
      const waiter = this.entries.shift()
      if (waiter !== undefined && !waiter.settled) this.entries.push(waiter)
    }
  }

  /**
   * Ensures the shared waiter timer fires no later than deadline
   * @param deadline monotonic timestamp in milliseconds
   */
  private ensureTimer(deadline: number): void {
    if (this.timer !== null && this.timerAt <= deadline) return

    if (this.timer !== null) clearTimeout(this.timer)

    const delay = Math.max(0, Math.ceil(deadline - performance.now()))
    this.timerAt = deadline
    this.timer = setTimeout(this.onSweep, delay)
    this.timer.unref()
  }

  /**
   * Expires timed-out waiters and compacts settled entries in one pass
   */
  private sweep(): void {
    this.timer = null
    this.timerAt = Number.POSITIVE_INFINITY
    if (this.closed) return

    const now = performance.now()
    const count = this.entries.length
    let earliest = Number.POSITIVE_INFINITY

    for (let index = 0; index < count; index++) {
      const waiter = this.entries.shift()
      if (waiter === undefined || waiter.settled) continue

      if (waiter.deadline <= now) {
        if (this.settle(waiter, false)) {
          this.onTimeout()
          waiter.deferred.reject(new Error('Acquire timed out'))
        }
        continue
      }

      if (waiter.deadline < earliest) earliest = waiter.deadline
      this.entries.push(waiter)
    }

    if (earliest !== Number.POSITIVE_INFINITY) {
      this.ensureTimer(earliest)
    }
  }
}
