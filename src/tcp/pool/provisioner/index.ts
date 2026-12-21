import type { Channel } from '../../../channel/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import type { PoolCloser } from '../closer/index.ts'
import type { PoolDialer } from '../dialer/index.ts'
import type { PoolIdleStore } from '../idle/index.ts'
import type { DialOutcome } from '../outcome/index.ts'
import type { PoolWaiterQueue } from '../queue/index.ts'
import type { PoolTracker } from '../tracker/index.ts'

/**
 * Coordinates foreground and background connection dialling for a pool
 * @class
 */
export class PoolProvisioner {
  /**
   * Milliseconds before the first retry of a failed dial
   */
  private static readonly firstRetryDelay: number = 100

  /**
   * Longest wait between retries
   */
  private static readonly maxRetryDelay: number = 5000

  /**
   * Minimum connections to retain
   */
  private readonly min: number

  /**
   * Maximum concurrent connections allowed
   */
  private readonly max: number

  /**
   * Default acquire timeout in milliseconds, or 0 for none
   */
  private readonly acquireTimeout: number

  /**
   * Shutdown coordinator
   */
  private readonly closer: PoolCloser

  /**
   * Outbound connection dialer
   */
  private readonly dialer: PoolDialer

  /**
   * Managed and leased channel ledger
   */
  private readonly tracker: PoolTracker

  /**
   * Idle channel store
   */
  private readonly idle: PoolIdleStore

  /**
   * Pending acquire waiter queue
   */
  private readonly waiters: PoolWaiterQueue

  /**
   * Invoked on each dial acquire timeout
   */
  private readonly onTimeout: () => void

  /**
   * In-flight background dials targeting queued waiters
   */
  private pendingWaiterDials: number

  /**
   * Failed tries at getting back to min in a row
   */
  private failures: number

  /**
   * Waits out a failed dial, or null
   */
  private retry: RuntimeTimeout | null

  /**
   * Builds a connection provisioner for a channel pool
   * @param min minimum connections to retain
   * @param max maximum concurrent connections allowed
   * @param acquireTimeout default acquire timeout in milliseconds, or 0
   * @param closer shutdown coordinator
   * @param dialer outbound connection dialer
   * @param tracker managed and leased channel ledger
   * @param idle idle channel store
   * @param waiters pending acquire waiter queue
   * @param onTimeout callback invoked on each dial timeout
   */
  public constructor(
    min: number,
    max: number,
    acquireTimeout: number,
    closer: PoolCloser,
    dialer: PoolDialer,
    tracker: PoolTracker,
    idle: PoolIdleStore,
    waiters: PoolWaiterQueue,
    onTimeout: () => void,
  ) {
    this.min = min
    this.max = max
    this.acquireTimeout = acquireTimeout
    this.closer = closer
    this.dialer = dialer
    this.tracker = tracker
    this.idle = idle
    this.waiters = waiters
    this.onTimeout = onTimeout
    this.pendingWaiterDials = 0
    this.failures = 0
    this.retry = null
  }

  /**
   * Total slots currently occupied by managed and connecting channels
   */
  public get totalCount(): number {
    return this.tracker.managedCount + this.dialer.active
  }

  /**
   * Opens a connection for an explicit acquire call with optional timeout and signal
   * @param timeout milliseconds allowed before timeout, or 0
   * @param signal caller abort signal
   */
  public async acquire(
    timeout: number,
    signal: AbortSignal | undefined,
  ): Promise<Channel> {
    const outcome = await this.dialer.connect(timeout, signal)
    if (outcome.channel === null) {
      if (!this.closer.isClosed) this.pump()
      if (this.closer.isClosed) throw new Error('Pool is closed')

      if (outcome.timedOut) {
        this.onTimeout()
        throw new Error('Acquire timed out')
      }

      if (signal?.aborted === true) {
        throw new Error('Acquire aborted', { cause: signal.reason })
      }

      throw outcome.error
    }

    const channel = outcome.channel
    if (this.closer.isClosed) {
      this.tracker.discardNew(channel)
      throw new Error('Pool is closed')
    }

    if (outcome.timedOut) {
      this.tracker.discardNew(channel)
      this.onTimeout()
      this.pump()
      throw new Error('Acquire timed out')
    }

    if (signal?.aborted === true) {
      this.tracker.discardNew(channel)
      this.pump()
      throw new Error('Acquire aborted', { cause: signal.reason })
    }

    this.tracker.track(channel)
    if (!this.tracker.isHealthy(channel)) {
      this.destroy(channel)
      this.pump()
      throw new Error('Channel is unhealthy')
    }

    this.tracker.lease(channel)
    return channel
  }

  /**
   * Opens connections concurrently up to min
   */
  public async warm(): Promise<void> {
    if (this.closer.isClosed) throw new Error('Pool is closed')

    const needed = Math.max(0, this.min - this.totalCount)
    if (needed === 0) return

    const dials: Promise<undefined>[] = []
    for (let index = 0; index < needed; index++) {
      dials.push(this.dialForIdle())
    }

    await Promise.all<undefined>(dials)
  }

  /**
   * Satisfies queued waiters with idle channels or background dials
   */
  public pump(): void {
    if (this.closer.isClosed) return

    while (this.waiters.active > 0) {
      const idle = this.idle.take()
      if (idle === null) break

      const waiter = this.waiters.take()
      if (waiter === null) {
        this.idle.push(idle)
        return
      }

      this.tracker.lease(idle)
      waiter.deferred.resolve(idle)
    }

    while (
      this.waiters.active > this.pendingWaiterDials &&
      this.totalCount < this.max
    ) {
      this.dialForWaiter()
    }
  }

  /**
   * Starts background dials to keep at least min connections alive
   */
  public replenish(): void {
    if (this.closer.isClosed || this.retry !== null) return

    while (this.totalCount < this.min) void this.refill()
  }

  /**
   * Drops a waiting retry
   */
  public stop(): void {
    if (this.retry !== null) clearTimeout(this.retry)
    this.retry = null
  }

  /**
   * Removes a channel from idle and ledger tracking and closes it
   * @param channel channel to destroy
   */
  public destroy(channel: Channel): void {
    this.idle.delete(channel)
    this.tracker.destroy(channel)
  }

  /**
   * Opens one connection towards min, trying again later if that fails
   */
  private async refill(): Promise<void> {
    try {
      await this.dialForIdle()
      this.failures = 0
    } catch {
      this.retryLater()
    }
  }

  /**
   * Waits longer after each failed dial before the next try
   */
  private retryLater(): void {
    if (this.closer.isClosed || this.retry !== null) return

    const delay = Math.min(
      PoolProvisioner.maxRetryDelay,
      PoolProvisioner.firstRetryDelay * 2 ** this.failures,
    )
    this.failures += 1
    this.retry = setTimeout((): void => {
      this.retry = null
      this.replenish()
    }, delay)
    this.retry.unref()
  }

  /**
   * Opens a background connection for a queued waiter
   */
  private dialForWaiter(): void {
    this.pendingWaiterDials += 1
    void this.runWaiterDial()
  }

  /**
   * Runs one background waiter dial with timeout and close cancellation
   */
  private async runWaiterDial(): Promise<void> {
    let outcome: DialOutcome
    try {
      outcome = await this.dialer.connect(this.acquireTimeout)
    } finally {
      this.pendingWaiterDials -= 1
    }

    if (outcome.channel === null) {
      if (this.closer.isClosed) return

      const waiter = this.waiters.take()
      if (waiter !== null) {
        waiter.deferred.reject(
          outcome.error instanceof Error
            ? outcome.error
            : new Error('Connection failed', { cause: outcome.error }),
        )
      }

      this.pump()
      return
    }

    this.admit(outcome.channel)
  }

  /**
   * Opens one idle connection for warm or min replenishment
   */
  private async dialForIdle(): Promise<undefined> {
    const outcome = await this.dialer.connect(this.acquireTimeout)
    if (outcome.channel === null) {
      if (!this.closer.isClosed) this.pump()
      throw outcome.error
    }

    this.admit(outcome.channel)
    return undefined
  }

  /**
   * Tracks a background-dialled channel and hands it to a waiter or idle storage
   * @param channel freshly connected channel
   */
  private admit(channel: Channel): void {
    if (this.closer.isClosed) {
      this.tracker.discardNew(channel)
      return
    }

    this.tracker.track(channel)
    if (!this.tracker.isHealthy(channel)) {
      this.destroy(channel)
      this.pump()
      return
    }

    const waiter = this.waiters.take()
    if (waiter !== null) {
      this.tracker.lease(channel)
      waiter.deferred.resolve(channel)
      return
    }

    this.idle.push(channel)
  }
}
