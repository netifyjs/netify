/**
 * Someone waiting for the socket to take a certain number of bytes
 */
type Waiter = {
  /**
   * Total written bytes that settle it
   */
  readonly target: number

  /**
   * The promise handed out
   */
  readonly result: PromiseWithResolvers<undefined>
}

/**
 * Flush promises waiting on accounted bytes
 * @class
 */
export class FlushWaiters {
  /**
   * Pending waiters in target order
   */
  private readonly list: Waiter[]

  /**
   * Starts with no waiters
   */
  public constructor() {
    this.list = []
  }

  /**
   * Returns a promise that settles at the given byte total
   * @param target accounted byte total required
   */
  public wait(target: number): Promise<void> {
    const last = this.list.at(-1)
    if (last?.target === target) return last.result.promise

    const result = Promise.withResolvers<undefined>()
    this.list.push({
      /**
       * Byte total that settles this waiter
       */
      target,
      /**
       * Deferred promise for this waiter
       */
      result,
    })
    return result.promise
  }

  /**
   * Resolves waiters whose byte target has been reached
   * @param accounted total bytes taken so far
   */
  public settle(accounted: number): void {
    const list = this.list
    let settled = 0
    while (settled < list.length) {
      const waiter = list[settled]
      if (waiter === undefined || waiter.target > accounted) break

      waiter.result.resolve(undefined)
      settled += 1
    }

    if (settled === list.length) list.length = 0
    else if (settled > 0) list.splice(0, settled)
  }

  /**
   * Rejects every pending waiter with an error
   * @param error why the channel failed
   */
  public fail(error: Error): void {
    for (const waiter of this.list.splice(0)) waiter.result.reject(error)
  }
}
