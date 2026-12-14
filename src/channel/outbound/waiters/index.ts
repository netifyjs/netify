import type { FlushWaiter } from '../waiter/index.ts'

/**
 * Settlement helpers for callers awaiting flushed()
 * @class
 */
export class FlushWaiters {
  /**
   * Shared singleton instance
   */
  public static readonly shared: FlushWaiters = new FlushWaiters()

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Returns a promise that resolves at the target byte count
   * @param waiters pending waiter queue
   * @param target total written bytes required
   */
  public enqueue(waiters: FlushWaiter[], target: number): Promise<void> {
    const last = waiters.at(-1)
    if (last?.target === target) return last.result.promise

    const result = Promise.withResolvers<undefined>()
    waiters.push({ target, result })
    return result.promise
  }

  /**
   * Resolves every waiter whose byte target has been written
   * @param waiters pending waiter queue
   * @param written total bytes accepted by the socket
   */
  public settle(waiters: FlushWaiter[], written: number): void {
    let settled = 0
    while (settled < waiters.length) {
      const waiter = waiters[settled]
      if (waiter === undefined || waiter.target > written) break

      waiter.result.resolve(undefined)
      settled += 1
    }

    if (settled === waiters.length) waiters.length = 0
    else if (settled > 0) waiters.splice(0, settled)
  }

  /**
   * Rejects and clears every pending waiter
   * @param waiters pending waiter queue
   * @param error failure to report
   */
  public rejectAll(waiters: FlushWaiter[], error: Error): void {
    for (const waiter of waiters.splice(0)) waiter.result.reject(error)
  }
}
