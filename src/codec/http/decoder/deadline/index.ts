import type { HandlerContext } from '../../../../channel/context/index.ts'
import type { RuntimeTimeout } from '../../../../runtime/types/index.ts'

/**
 * Called once a head runs out of time
 */
export type HeadExpiry = (context: HandlerContext) => void

/**
 * Clock on a message head, and on the pace of its body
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
   * Fewest bytes a body may bring in one window
   */
  private readonly quota: number

  /**
   * Told about a message that ran out of time
   */
  private readonly expiry: HeadExpiry

  /**
   * Looks at the clock once the timer fires
   */
  private readonly check: () => void

  /**
   * performance.now() at the start of the window, or -1
   */
  private since: number

  /**
   * Channel bytes read before the body window, or -1 for a head
   */
  private mark: number

  /**
   * Pending timer, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Slot the message came through, or null
   */
  private context: HandlerContext | null

  /**
   * @param timeout ms a head gets from its first bytes
   * @param expiry told about a message that ran out of time
   * @param minBodyRate bytes per second a body has to keep up
   */
  public constructor(timeout: number, expiry: HeadExpiry, minBodyRate = 0) {
    this.timeout = timeout
    this.quota = Math.max(1, Math.ceil((minBodyRate * timeout) / 1000))
    this.expiry = expiry
    this.check = (): void => {
      this.timer = null
      this.expire()
    }
    this.since = -1
    this.mark = -1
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
    this.mark = -1
    this.context = context
    if (this.timer === null) this.schedule(this.timeout)
  }

  /**
   * Starts the clock on a body unless it's already running
   * @param context slot the body is coming through
   */
  public startBody(context: HandlerContext): void {
    if (this.since !== -1) return

    this.start(context)
    this.mark = context.channel.bytesRead
  }

  /**
   * Stops the clock on whatever arrived in full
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
   * Gives up on a late head or a body that fell behind
   */
  private expire(): void {
    const context = this.context
    if (this.since === -1 || context === null) return

    const left = this.since + this.timeout - performance.now()
    if (left > 0) {
      this.schedule(left)
      return
    }

    const channel = context.channel
    const kept = this.mark !== -1 && channel.bytesRead - this.mark >= this.quota
    if (channel.isReadPaused || kept) {
      if (this.mark !== -1) {
        this.since = performance.now()
        this.mark = channel.bytesRead
      }

      this.schedule(this.timeout)
      return
    }

    this.cancel()
    this.expiry(context)
  }
}
