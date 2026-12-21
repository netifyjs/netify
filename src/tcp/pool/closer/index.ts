/**
 * Coordinates pool drain, forced close and in-flight channel close promises
 * @class
 */
export class PoolCloser {
  /**
   * In-flight channel close promises
   */
  private readonly closingChannels: Set<Promise<void>>

  /**
   * Whether the pool has stopped accepting acquires
   */
  private closed: boolean

  /**
   * Shared close or drain completion promise, or null
   */
  private closingPromise: Promise<void> | null

  /**
   * Resolves once all leased channels finish during a drain, or null
   */
  private drainWaiter: PromiseWithResolvers<undefined> | null

  /**
   * Cancels an active drain wait early, or null
   */
  private drainCancel: (() => void) | null

  /**
   * Builds a shutdown coordinator for a channel pool
   */
  public constructor() {
    this.closingChannels = new Set<Promise<void>>()
    this.closed = false
    this.closingPromise = null
    this.drainWaiter = null
    this.drainCancel = null
  }

  /**
   * Whether the pool is closed or draining
   */
  public get isClosed(): boolean {
    return this.closed
  }

  /**
   * Tracks an in-flight channel close promise for drain and close settlement
   * @param promise close completion promise
   */
  public track(promise: Promise<void>): void {
    this.closingChannels.add(promise)

    const cleanup = (): void => {
      this.closingChannels.delete(promise)
    }
    void promise.then(cleanup, cleanup)
  }

  /**
   * Resolves the active drain waiter once no leased channels remain
   * @param leasedCount current number of leased channels
   */
  public notifyIfIdle(leasedCount: number): void {
    if (leasedCount > 0 || this.drainWaiter === null) return

    const waiter = this.drainWaiter
    this.drainWaiter = null
    waiter.resolve(undefined)
  }

  /**
   * Transitions into drain, waits for leased channels up to timeout and closes leftovers
   * @param timeout milliseconds to wait for leased channels
   * @param signal optional abort signal cancelling the wait early
   * @param onBegin stops timers, rejects waiters and closes idle channels
   * @param closeAll closes any remaining managed channels
   * @param leasedCount reads the current count of leased channels
   */
  public drain(
    timeout: number,
    signal: AbortSignal | undefined,
    onBegin: () => void,
    closeAll: () => void,
    leasedCount: () => number,
  ): Promise<void> {
    if (this.closingPromise !== null) return this.closingPromise

    this.closed = true
    onBegin()

    this.closingPromise = this.finishDrain(
      timeout,
      signal,
      closeAll,
      leasedCount,
    )
    return this.closingPromise
  }

  /**
   * Cancels an active drain wait or closes every managed channel immediately
   * @param onBegin stops timers, rejects waiters and closes all managed channels
   */
  public close(onBegin: () => void): Promise<void> {
    if (this.closingPromise !== null) {
      const cancel = this.drainCancel
      this.drainCancel = null
      cancel?.()
      return this.closingPromise
    }

    this.closed = true
    onBegin()

    this.closingPromise = this.awaitClosings()
    return this.closingPromise
  }

  /**
   * Waits for leased channels to release within timeout, then closes leftovers
   * @param timeout milliseconds to wait for leased channels
   * @param signal optional abort signal cancelling the wait early
   * @param closeAll closes any remaining managed channels
   * @param leasedCount reads the current count of leased channels
   */
  private async finishDrain(
    timeout: number,
    signal: AbortSignal | undefined,
    closeAll: () => void,
    leasedCount: () => number,
  ): Promise<void> {
    if (leasedCount() > 0 && timeout > 0 && signal?.aborted !== true) {
      const waiter = Promise.withResolvers<undefined>()
      this.drainWaiter = waiter

      const expiry = Promise.withResolvers<undefined>()
      const cancel = (): void => {
        expiry.resolve(undefined)
      }
      this.drainCancel = cancel

      const timer = setTimeout(cancel, timeout)
      timer.unref()

      if (signal !== undefined) {
        signal.addEventListener('abort', cancel, {
          /**
           * Fires at most once
           */
          once: true,
        })
      }

      try {
        await Promise.race<undefined>([waiter.promise, expiry.promise])
      } finally {
        if (this.drainWaiter === waiter) this.drainWaiter = null
        if (this.drainCancel === cancel) this.drainCancel = null
        clearTimeout(timer)
        if (signal !== undefined) {
          signal.removeEventListener('abort', cancel)
        }
      }
    }

    closeAll()
    await this.awaitClosings()
  }

  /**
   * Waits for all in-flight channel closes to settle
   */
  private async awaitClosings(): Promise<void> {
    while (this.closingChannels.size > 0) {
      await Promise.allSettled<unknown>([...this.closingChannels])
    }
  }
}
