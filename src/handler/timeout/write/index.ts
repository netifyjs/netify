import { OutboundHandlerAdapter } from '../../../channel/handler/outbound/index.ts'
import { resolved } from '../../../channel/resolved/index.ts'
import { WriteTimeoutError } from '../error/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * A pending write or batch
 */
type Deadline = {
  /**
   * Deadline from performance.now()
   */
  readonly at: number

  /**
   * Still waiting on the write
   */
  open: boolean
}

/**
 * Closes the channel on a slow write
 * @class
 */
export class WriteTimeoutHandler extends OutboundHandlerAdapter {
  /**
   * Longest timeout a timer can hold, in ms
   */
  public static readonly longest: number = 2 ** 31 - 1

  /**
   * How long each write gets, in ms
   */
  private readonly timeout: number

  /**
   * Writes still in flight, oldest first
   */
  private readonly deadlines: Deadline[]

  /**
   * Timer for the oldest deadline, or null
   */
  private timer: Timer | null

  /**
   * Last write promise hooked, or null
   */
  private tracked: Promise<void> | null

  /**
   * Set after the first timeout so we only raise it once
   */
  private fired: boolean

  /**
   * Closes connections on slow writes
   * @param timeout how long a single write can take, in ms
   */
  public constructor(timeout: number) {
    super()

    if (!(timeout > 0 && timeout <= WriteTimeoutHandler.longest)) {
      throw new RangeError('Timeout is invalid')
    }

    this.timeout = timeout
    this.deadlines = []
    this.timer = null
    this.tracked = null
    this.fired = false
  }

  /**
   * Puts a deadline on the write
   * @param context where the write gets passed on
   * @param message what to send
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    const promise = context.write(message)
    if (promise === resolved || promise === this.tracked) return promise

    this.tracked = promise
    this.trim()
    const deadline: Deadline = {
      at: performance.now() + this.timeout,
      open: true,
    }
    const settle = (): void => {
      deadline.open = false
    }

    this.deadlines.push(deadline)
    void promise.then(settle, settle)
    if (this.timer === null) this.arm(context, this.timeout)
    return promise
  }

  /**
   * Drops the timer and every deadline
   */
  public handlerRemoved(): void {
    if (this.timer !== null) clearTimeout(this.timer)

    this.timer = null
    this.tracked = null
    this.deadlines.length = 0
  }

  /**
   * Forgets the settled writes at the front
   */
  private trim(): void {
    const deadlines = this.deadlines

    while (deadlines[0]?.open === false) deadlines.shift()
  }

  /**
   * Arms the timer
   * @param context where the writes went
   * @param delay ms to the oldest deadline
   */
  private arm(context: HandlerContext, delay: number): void {
    const timer = setTimeout((): void => {
      this.timer = null
      this.sweep(context)
    }, delay)
    timer.unref()

    this.timer = timer
  }

  /**
   * Times out the oldest write if it's overdue
   * @param context where the writes went
   */
  private sweep(context: HandlerContext): void {
    this.trim()

    const oldest = this.deadlines[0]
    if (oldest === undefined) return

    const remaining = oldest.at - performance.now()
    if (remaining > 0) {
      this.arm(context, remaining)
      return
    }

    this.deadlines.length = 0
    this.expire(context)
  }

  /**
   * Fires a WriteTimeoutError on the channel's executor, then closes
   * @param context the context the slow write went through
   */
  private expire(context: HandlerContext): void {
    if (this.fired) return
    this.fired = true

    void context.channel.execute(async (): Promise<void> => {
      await context.fireExceptionCaught(new WriteTimeoutError())
      await context.close()
    })
  }
}
