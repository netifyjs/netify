import type { HandlerContext } from '../../../channel/context/index.ts'
import { DuplexHandlerAdapter } from '../../../channel/handler/duplex/index.ts'
import type { Outcome } from '../../../channel/handler/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import { IdleStateEvent } from '../event/index.ts'
import { type IdleState, IdleTracker } from '../tracker/index.ts'

/**
 * Timeouts in ms, leave one out or set it to 0 to switch it off
 */
export type IdleOptions = {
  /**
   * Quiet time on the read side before it fires
   */
  readonly readerIdle?: number

  /**
   * Write idle time before firing
   */
  readonly writerIdle?: number

  /**
   * Fires after both sides are quiet this long
   */
  readonly allIdle?: number
}

/**
 * Watches for quiet periods, handy for heartbeats and dropping dead peers
 * @class
 */
export class IdleStateHandler extends DuplexHandlerAdapter {
  /**
   * Longest timeout a timer can hold, in ms
   */
  public static readonly longest: number = 2 ** 31 - 1

  /**
   * Resolved option values, 0 means that one is off
   */
  private readonly timeouts: ReadonlyMap<IdleState, number>

  /**
   * At most one pending setTimeout per state
   */
  private readonly timers: Map<IdleState, RuntimeTimeout>

  /**
   * Read and write activity clocks
   */
  private readonly tracker: IdleTracker

  /**
   * Stamps flushed bytes reaching the socket
   */
  private readonly wrote: () => void

  /**
   * Stops watching after a failed flush
   */
  private readonly unwatched: () => void

  /**
   * Checks flushed bytes right after a read ends
   */
  private readonly afterRead: () => void

  /**
   * Hands an error from an async channelIdle to the pipeline
   */
  private readonly failed: (error: unknown) => void

  /**
   * Whether read activity is tracked
   */
  private readonly watchReads: boolean

  /**
   * Whether write activity is tracked
   */
  private readonly watchWrites: boolean

  /**
   * Slot it was started in, or null
   */
  private context: HandlerContext | null

  /**
   * Whether a flush is being watched
   */
  private watching: boolean

  /**
   * Whether a post-read write check is queued
   */
  private deferredWrite: boolean

  /**
   * Guards against starting the timers twice
   */
  private started: boolean

  /**
   * Watches one connection for idle time
   * @param options which timeouts to watch
   */
  public constructor(options: IdleOptions) {
    super()

    const reason = IdleStateHandler.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const readerIdle = options.readerIdle ?? 0
    const writerIdle = options.writerIdle ?? 0
    const allIdle = options.allIdle ?? 0
    this.timeouts = new Map<IdleState, number>([
      ['reader', readerIdle],
      ['writer', writerIdle],
      ['all', allIdle],
    ])
    this.watchReads = readerIdle > 0 || allIdle > 0
    this.watchWrites = writerIdle > 0 || allIdle > 0
    this.timers = new Map<IdleState, RuntimeTimeout>()
    this.tracker = new IdleTracker()
    this.context = null
    this.watching = false
    this.deferredWrite = false
    this.started = false
    this.wrote = (): void => {
      this.watching = false
      this.tracker.markWrite()

      const context = this.context
      if (context !== null && context.channel.pendingBytes > 0) {
        this.watch(context)
      }
    }
    this.unwatched = (): void => {
      this.watching = false
    }
    this.afterRead = (): void => {
      if (!this.deferredWrite) return
      this.deferredWrite = false

      const context = this.context
      if (!this.started || context === null || this.watching) return

      this.watch(context)
    }
    this.failed = (error: unknown): void => {
      this.context?.pipeline.fireExceptionCaught(error)
    }
  }

  /**
   * Error text for a timeout no timer can hold, or null
   * @param options timeouts to check
   */
  private static refusal(options: IdleOptions): string | null {
    const values = [
      options.readerIdle ?? 0,
      options.writerIdle ?? 0,
      options.allIdle ?? 0,
    ]

    if (values.some((value: number): boolean => value < 0)) {
      return 'Timeout is negative'
    }

    if (
      values.some(
        (value: number): boolean => !(value <= IdleStateHandler.longest),
      )
    ) {
      return 'Timeout is invalid'
    }

    return null
  }

  /**
   * Covers being added to a channel that's already live
   * @param context its slot, with the channel to check
   */
  public handlerAdded(context: HandlerContext): void {
    if (context.channel.isActive) this.start(context)
  }

  /**
   * Clears its timers on the way out
   */
  public handlerRemoved(): void {
    this.stop()
  }

  /**
   * Clocks start with the connection
   * @param context where the event carries on
   */
  public override channelActive(context: HandlerContext): void {
    this.start(context)
    context.fireChannelActive()
  }

  /**
   * Nothing to watch once the connection is gone
   * @param context where the event carries on
   */
  public override channelInactive(context: HandlerContext): void {
    this.stop()
    context.fireChannelInactive()
  }

  /**
   * Marks a read as started
   * @param context where the read carries on
   * @param message passed along untouched
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (this.watchReads) this.tracker.markReadStart()

    context.fireChannelRead(message)
  }

  /**
   * Restarts the reader and all clocks
   * @param context where the event carries on
   */
  public override channelReadComplete(context: HandlerContext): void {
    if (this.watchReads) this.tracker.markReadEnd()

    context.fireChannelReadComplete()
  }

  /**
   * Flushes and counts the bytes once they reach the socket
   * @param context where the flush carries on
   */
  public override flush(context: HandlerContext): void {
    context.flush()
    if (!this.watchWrites || this.watching || !this.started) return

    if (context.channel.isReading) {
      if (!this.deferredWrite) {
        this.deferredWrite = true
        context.channel.afterRead(this.afterRead)
      }

      return
    }

    this.watch(context)
  }

  /**
   * Override this to react to idleness yourself, by default it fires a user event
   * @param context where the event gets fired from
   * @param event which timeout went off
   */
  protected channelIdle(
    context: HandlerContext,
    event: IdleStateEvent,
  ): Outcome {
    context.fireUserEventTriggered(event)
  }

  /**
   * Waits for flushed bytes to reach the socket
   * @param context the slot it sits in
   */
  private watch(context: HandlerContext): void {
    if (context.channel.pendingBytes === 0) {
      if (context.channel.isActive) this.tracker.markWrite()
      return
    }

    this.watching = true
    context.channel.flushed().then(this.wrote, this.unwatched)
  }

  /**
   * Resets both clocks and kicks off a timer for each timeout that's on
   * @param context used by the timers later
   */
  private start(context: HandlerContext): void {
    if (this.started) return
    this.started = true
    this.context = context

    this.tracker.reset(performance.now())
    for (const [state, timeout] of this.timeouts) {
      if (timeout === 0) continue
      this.schedule(context, state, timeout)
    }
  }

  /**
   * Clears every timer and stops checks that are already queued from firing
   */
  private stop(): void {
    this.started = false
    this.context = null
    this.deferredWrite = false

    for (const timer of this.timers.values()) clearTimeout(timer)
    this.timers.clear()
  }

  /**
   * Arms the timer for one timeout
   * @param context used to reach the channel
   * @param state which timeout this timer is for
   * @param delay ms before the check
   */
  private schedule(
    context: HandlerContext,
    state: IdleState,
    delay: number,
  ): void {
    const timer = setTimeout((): void => {
      try {
        this.check(context, state)
      } catch (error) {
        context.pipeline.fireExceptionCaught(error)
      }
    }, delay)
    timer.unref()

    this.timers.set(state, timer)
  }

  /**
   * Fires if the full timeout has passed, otherwise re-arms for the time left
   * @param context where the event gets fired from
   * @param state which timeout to check
   */
  private check(context: HandlerContext, state: IdleState): void {
    if (!this.started) return

    const timeout = this.timeouts.get(state) ?? 0
    if (this.tracker.isReading && state !== 'writer') {
      this.schedule(context, state, timeout)
      return
    }

    const elapsed = performance.now() - this.tracker.lastActivity(state)
    const remaining = timeout - elapsed
    if (remaining > 0) {
      this.schedule(context, state, remaining)
      return
    }

    this.schedule(context, state, timeout)
    const outcome = this.channelIdle(
      context,
      new IdleStateEvent(state, this.tracker.spend(state)),
    )
    if (outcome !== undefined) outcome.then(undefined, this.failed)
  }
}
