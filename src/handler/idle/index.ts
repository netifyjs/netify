import { DuplexHandlerAdapter } from '../../channel/handler/duplex/index.ts'
import type {} from '../../channel/handler/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { resolved } from '../../channel/resolved/index.ts'

/**
 * Reads only, writes only, or neither
 */
export type IdleState = 'reader' | 'writer' | 'all'

/**
 * Timeouts in ms, leave one out or set it to 0 to switch it off
 */
export type IdleOptions = {
  /**
   * Quiet time on the read side before we fire
   */
  readonly readerIdle?: number

  /**
   * Write idle time before firing
   */
  readonly writerIdle?: number

  /**
   * Fires when neither side has done anything for this long
   */
  readonly allIdle?: number
}

/**
 * What shows up in userEventTriggered when a timeout passes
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
   * @param first true unless we've already fired since the last activity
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
  private readonly timers: Map<IdleState, Timer>

  /**
   * Stamps a finished write
   */
  private readonly wrote: () => void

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
   * performance.now() when the last write finished
   */
  private lastWrite: number

  /**
   * Last write promise hooked, or null
   */
  private tracked: Promise<void> | null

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

    this.timeouts = new Map<IdleState, number>([
      ['reader', options.readerIdle ?? 0],
      ['writer', options.writerIdle ?? 0],
      ['all', options.allIdle ?? 0],
    ])
    this.timers = new Map<IdleState, Timer>()
    this.readerFirst = true
    this.writerFirst = true
    this.allFirst = true
    this.reading = false
    this.lastRead = 0
    this.lastWrite = 0
    this.tracked = null
    this.started = false
    this.wrote = (): void => {
      this.lastWrite = performance.now()
      this.writerFirst = true
      this.allFirst = true
    }
  }

  /**
   * Ignores a failed write
   */
  private static readonly ignore: () => undefined = (): undefined => undefined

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
   * @param context gives us the channel to check
   */
  public handlerAdded(context: HandlerContext): void {
    if (context.channel.isActive) this.start(context)
  }

  /**
   * No timers left behind once we're out
   */
  public handlerRemoved(): void {
    this.stop()
  }

  /**
   * Clocks start when the connection comes up
   * @param context where the event carries on
   */
  public override async channelActive(context: HandlerContext): Promise<void> {
    this.start(context)
    await context.fireChannelActive()
  }

  /**
   * Nothing to watch once the connection is gone
   * @param context where the event carries on
   */
  public override async channelInactive(
    context: HandlerContext,
  ): Promise<void> {
    this.stop()
    await context.fireChannelInactive()
  }

  /**
   * Marks a read as started
   * @param context where the read carries on
   * @param message passed along untouched
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    this.reading = true
    this.readerFirst = true
    this.allFirst = true

    return context.fireChannelRead(message)
  }

  /**
   * Restarts the reader and all clocks
   * @param context where the event carries on
   */
  public override channelReadComplete(context: HandlerContext): Promise<void> {
    this.reading = false
    this.lastRead = performance.now()

    return context.fireChannelReadComplete()
  }

  /**
   * Only counts the write once it's actually gone out, failures don't count
   * @param context where the write carries on
   * @param message passed along untouched
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    const promise = context.write(message)
    if (promise === resolved || promise === this.tracked) return promise

    this.tracked = promise
    void promise.then(this.wrote, IdleStateHandler.ignore)
    return promise
  }

  /**
   * Override this to react to idleness yourself, by default it fires a user event
   * @param context where the event gets fired from
   * @param event which timeout went off
   */
  protected channelIdle(
    context: HandlerContext,
    event: IdleStateEvent,
  ): Promise<void> {
    return context.fireUserEventTriggered(event)
  }

  /**
   * Resets both clocks and kicks off a timer for each timeout that's on
   * @param context needed later when the timers fire
   */
  private start(context: HandlerContext): void {
    if (this.started) return
    this.started = true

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

    for (const timer of this.timers.values()) clearTimeout(timer)
    this.timers.clear()
  }

  /**
   * The check runs on the channel's executor so it stays in order with events
   * @param context used to reach the channel
   * @param state which timeout this timer is for
   * @param delay ms until the check
   */
  private schedule(
    context: HandlerContext,
    state: IdleState,
    delay: number,
  ): void {
    const timer = setTimeout((): void => {
      void context.channel.execute((): Promise<void> =>
        this.check(context, state),
      )
    }, delay)
    timer.unref()

    this.timers.set(state, timer)
  }

  /**
   * Fires if the full timeout has passed, otherwise re-arms for the time left
   * @param context where the event gets fired from
   * @param state which timeout to check
   */
  private async check(
    context: HandlerContext,
    state: IdleState,
  ): Promise<void> {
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
    await this.channelIdle(
      context,
      new IdleStateEvent(state, this.spend(state)),
    )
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
