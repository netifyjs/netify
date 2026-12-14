import type { RuntimeTimeout } from '../../runtime/types/index.ts'

/**
 * Backoff for bringing crashed workers back
 * @class
 */
export class RestartPolicy {
  /**
   * A worker that lives this long counts as started
   */
  public static readonly stableAfter: number = 10_000

  /**
   * Wait before the second quick restart
   */
  private static readonly firstDelay: number = 250

  /**
   * Longest wait between restarts
   */
  private static readonly maxDelay: number = 10_000

  /**
   * Quick crashes in a row, per slot
   */
  private readonly crashes: number[]

  /**
   * Restarts waiting out their backoff, per slot
   */
  private readonly timers: (RuntimeTimeout | null)[]

  /**
   * Whether a waiting restart keeps the process alive
   */
  private readonly keepAlive: boolean

  /**
   * @param slots how many workers it looks after
   * @param keepAlive whether a waiting restart holds the process open
   */
  public constructor(slots: number, keepAlive: boolean) {
    this.crashes = Array.from({ length: slots }, (): number => 0)
    this.timers = Array.from({ length: slots }, (): null => null)
    this.keepAlive = keepAlive
  }

  /**
   * Milliseconds the next restart of a slot waits
   * @param slot which worker
   */
  private delayOf(slot: number): number {
    const crashes = this.crashes[slot] ?? 0
    if (crashes <= 1) return 0

    return Math.min(
      RestartPolicy.maxDelay,
      RestartPolicy.firstDelay * 2 ** (crashes - 2),
    )
  }

  /**
   * Brings a slot back now or after its backoff
   * @param slot which worker crashed
   * @param stable whether it ran long enough to start the count over
   * @param spawn starts the replacement
   */
  public restart(slot: number, stable: boolean, spawn: () => void): void {
    const existing = this.timers[slot] ?? null
    if (existing !== null) {
      clearTimeout(existing)
      this.timers[slot] = null
    }

    this.crashes[slot] = stable ? 0 : (this.crashes[slot] ?? 0) + 1

    const delay = this.delayOf(slot)
    if (delay === 0) {
      spawn()
      return
    }

    const timer = setTimeout((): void => {
      this.timers[slot] = null
      spawn()
    }, delay)
    if (!this.keepAlive) timer.unref()
    this.timers[slot] = timer
  }

  /**
   * Starts a slot's crash count over
   * @param slot a worker that did its job
   */
  public settle(slot: number): void {
    this.crashes[slot] = 0
  }

  /**
   * Drops every waiting restart
   */
  public cancel(): void {
    for (const timer of this.timers) {
      if (timer !== null) clearTimeout(timer)
    }

    this.timers.fill(null)
  }
}
