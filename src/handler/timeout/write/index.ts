import { OutboundHandlerAdapter } from '../../../channel/handler/outbound/index.ts'
import { WriteTimeoutError } from '../error/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'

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
   * How long each flushed batch gets, in ms
   */
  private readonly timeout: number

  /**
   * Timer for the batch being watched, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Settles once the watched batch is on the socket, or null
   */
  private pending: Promise<void> | null

  /**
   * Checks remaining bytes right after a read ends
   */
  private readonly afterRead: () => void

  /**
   * Context queued for a post-read check, or null
   */
  private deferredContext: HandlerContext | null

  /**
   * Set after the first timeout
   */
  private fired: boolean

  /**
   * Closes connections on slow writes
   * @param timeout how long a flushed batch can take, in ms
   */
  public constructor(timeout: number) {
    super()

    if (!(timeout > 0 && timeout <= WriteTimeoutHandler.longest)) {
      throw new RangeError('Timeout is invalid')
    }

    this.timeout = timeout
    this.timer = null
    this.pending = null
    this.deferredContext = null
    this.fired = false
    this.afterRead = (): void => {
      const context = this.deferredContext
      this.deferredContext = null
      if (context !== null && this.pending === null) this.watch(context)
    }
  }

  /**
   * Flushes and puts a deadline on the bytes still waiting
   * @param context where the flush gets passed on
   */
  public override flush(context: HandlerContext): void {
    context.flush()
    if (this.pending !== null) return

    if (context.channel.isReading) {
      if (this.deferredContext === null) {
        this.deferredContext = context
        context.channel.afterRead(this.afterRead)
      }

      return
    }

    this.watch(context)
  }

  /**
   * Drops the timer
   */
  public handlerRemoved(): void {
    if (this.timer !== null) clearTimeout(this.timer)

    this.timer = null
    this.pending = null
    this.deferredContext = null
  }

  /**
   * Starts the clock on what's queued
   * @param context where the writes went
   */
  private watch(context: HandlerContext): void {
    const channel = context.channel
    if (this.fired || channel.pendingBytes === 0) return

    const pending = channel.flushed()
    const done = (): void => {
      if (this.pending !== pending) return

      if (this.timer !== null) clearTimeout(this.timer)
      this.timer = null
      this.pending = null
      this.watch(context)
    }

    const timer = setTimeout((): void => {
      this.timer = null
      this.expire(context)
    }, this.timeout)
    timer.unref()

    this.pending = pending
    this.timer = timer
    pending.then(done, done)
  }

  /**
   * Fires a WriteTimeoutError, then drops the connection
   * @param context the context the slow write went through
   */
  private expire(context: HandlerContext): void {
    if (this.fired) return
    this.fired = true

    try {
      context.fireExceptionCaught(new WriteTimeoutError())
      void context.channel.abort()
    } catch (error) {
      context.pipeline.fireExceptionCaught(error)
    }
  }
}
