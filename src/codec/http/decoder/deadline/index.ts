import type { HandlerContext } from '../../../../channel/context/index.ts'
import type { RuntimeTimeout } from '../../../../runtime/types/index.ts'

/**
 * Called once a head runs out of time
 */
export type HeadExpiry = (context: HandlerContext) => void

/**
 * Gives a message head a fixed time to arrive in full
 * @class
 */
export class HeadDeadline {
  /**
   * Longest delay a timer can hold, in ms
   */
  public static readonly longest: number = 2 ** 31 - 1

  /**
   * Ms a head gets from its first bytes
   */
  private readonly timeout: number

  /**
   * Told about a head that ran out of time
   */
  private readonly expiry: HeadExpiry

  /**
   * Looks at the clock once the timer fires
   */
  private readonly check: () => void

  /**
   * performance.now() at the head's first bytes, or -1
   */
  private since: number

  /**
   * Pending timer, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Slot the head came through, or null
   */
  private context: HandlerContext | null

  /**
   * @param timeout ms a head gets from its first bytes
   * @param expiry told about a head that ran out of time
   */
  public constructor(timeout: number, expiry: HeadExpiry) {
    this.timeout = timeout
    this.expiry = expiry
    this.check = (): void => {
      this.timer = null
      this.expire()
    }
    this.since = -1
    this.timer = null
    this.context = null
  }

  /**
   * Starts the clock on a head unless it's already running
   * @param context slot the head is coming through
   */
  public start(context: HandlerContext): void {
    if (this.since !== -1) return

    this.since = performance.now()
    this.context = context
    if (this.timer === null) this.schedule(this.timeout)
  }

  /**
   * Stops the clock on a head that arrived in full
   */
  public stop(): void {
    this.since = -1
  }

  /**
   * Drops the timer for good
   */
  public cancel(): void {
    this.since = -1
    this.context = null
    if (this.timer !== null) clearTimeout(this.timer)

    this.timer = null
  }

  /**
   * Sets the timer
   * @param delay ms to wait
   */
  private schedule(delay: number): void {
    const timer = setTimeout(this.check, Math.ceil(delay))
    timer.unref()

    this.timer = timer
  }

  /**
   * Gives up on a late head, giving paused reads more time
   */
  private expire(): void {
    const context = this.context
    if (this.since === -1 || context === null) return

    const left = this.since + this.timeout - performance.now()
    if (left > 0) {
      this.schedule(left)
      return
    }

    if (context.channel.isReadPaused) {
      this.schedule(this.timeout)
      return
    }

    this.cancel()
    this.expiry(context)
  }
}
