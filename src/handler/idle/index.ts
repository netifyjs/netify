import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import type { Outcome } from '../../channel/handler/index.ts'
import type { RuntimeTimeout } from '../../runtime/types/index.ts'

/**
 * Reads only, writes only, or neither
 */
export type IdleState = 'reader' | 'writer' | 'all'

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
 * What userEventTriggered gets for a passed timeout
 * @class
 */
export class IdleStateEvent {
  /**
   * Tells you which timeout went off
   */
  public readonly state: IdleState

  /**
   * False on repeat events while the channel stays quiet
   */
  public readonly first: boolean

  /**
   * Built by IdleStateHandler, you shouldn't need to make these
   * @param state which timeout went off
   * @param first false for repeats since the last activity
   */
  public constructor(state: IdleState, first: boolean) {
    this.state = state
    this.first = first
  }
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
   * Reader idle hasn't fired yet
   */
  private readerFirst: boolean

  /**
   * Writer idle hasn't fired yet
   */
  private writerFirst: boolean

  /**
   * All idle hasn't fired yet
   */
  private allFirst: boolean

  /**
   * Inside a read batch
   */
  private reading: boolean

  /**
   * End of the last read batch
   */
  private lastRead: number

  /**
   * performance.now() of the last finished write
   */
  private lastWrite: number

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
   * Whether read activity is tracked
   */
  private readonly watchReads: boolean

  /**
   * Whether write activity is tracked
   */
  private readonly watchWrites: boolean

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
    this.readerFirst = true
    this.writerFirst = true
    this.allFirst = true
    this.reading = false
    this.lastRead = 0
    this.lastWrite = 0
    this.context = null
    this.watching = false
    this.deferredWrite = false
    this.started = false
    this.wrote = (): void => {
      this.watching = false
      this.lastWrite = performance.now()
      this.writerFirst = true
      this.allFirst = true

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
      if (context.channel.pendingBytes === 0) {
        if (context.channel.isActive) {
          this.lastWrite = performance.now()
          this.writerFirst = true
          this.allFirst = true
        }

        return
      }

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
    if (this.watchReads) {
      this.reading = true
      this.readerFirst = true
      this.allFirst = true
    }

    context.fireChannelRead(message)
  }

  /**
   * Restarts the reader and all clocks
   * @param context where the event carries on
   */
  public override channelReadComplete(context: HandlerContext): void {
    if (this.watchReads) {
      this.reading = false
      this.lastRead = performance.now()
    }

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

    const now = performance.now()
    this.lastRead = now
    this.lastWrite = now
    this.reading = false
    this.readerFirst = true
    this.writerFirst = true
    this.allFirst = true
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
    if (this.reading && state !== 'writer') {
      this.schedule(context, state, timeout)
      return
    }

    const remaining = timeout - (performance.now() - this.lastActivity(state))
    if (remaining > 0) {
      this.schedule(context, state, remaining)
      return
    }

    this.schedule(context, state, timeout)
    const outcome = this.channelIdle(
      context,
      new IdleStateEvent(state, this.spend(state)),
    )
    if (outcome !== undefined) outcome.then(undefined, this.failed)
  }

  /**
   * Claims the first event since activity
   * @param state which timeout fired
   */
  private spend(state: IdleState): boolean {
    if (state === 'reader') {
      const first = this.readerFirst
      this.readerFirst = false
      return first
    }

    if (state === 'writer') {
      const first = this.writerFirst
      this.writerFirst = false
      return first
    }

    const first = this.allFirst
    this.allFirst = false
    return first
  }

  /**
   * For all it's whichever of read or write happened more recently
   * @param state which clock to read
   */
  private lastActivity(state: IdleState): number {
    if (state === 'reader') return this.lastRead
    if (state === 'writer') return this.lastWrite

    return Math.max(this.lastRead, this.lastWrite)
  }
}
