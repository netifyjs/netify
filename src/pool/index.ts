import type { Bootstrap, ConnectOptions } from '../bootstrap/client/index.ts'
import type { DrainOptions } from '../bootstrap/listener/index.ts'
import type { Channel } from '../channel/index.ts'
import { RingQueue } from '../queue/index.ts'
import type { RuntimeTimeout } from '../runtime/types/index.ts'

/**
 * Settings for an outbound channel pool
 */
export type ChannelPoolOptions = {
  /**
   * Client bootstrap used to open new connections
   */
  readonly bootstrap: Bootstrap

  /**
   * Target TCP or Unix address
   */
  readonly address: ConnectOptions

  /**
   * Minimum connections to retain and warm, 0 by default
   */
  readonly min?: number

  /**
   * Maximum concurrent connections allowed
   */
  readonly max: number

  /**
   * Maximum queued waiters allowed, 1024 by default and 0 for unlimited
   */
  readonly maxWaiters?: number

  /**
   * Default milliseconds a waiter can wait, 5000 by default and 0 for none
   */
  readonly acquireTimeout?: number

  /**
   * Milliseconds an idle connection above min stays open, 60000 by default and 0 for none
   */
  readonly idleTimeout?: number

  /**
   * Checks whether a channel is fit for reuse
   */
  readonly healthCheck?: (channel: Channel) => boolean
}

/**
 * Per-call settings for ChannelPool.acquire
 */
export type PoolAcquireOptions = {
  /**
   * Milliseconds to wait before timing out, 0 for none
   */
  readonly timeout?: number

  /**
   * Cancels the acquire if aborted
   */
  readonly signal?: AbortSignal
}

/**
 * Live counters for a channel pool
 */
export type ChannelPoolStats = {
  /**
   * Managed plus in-flight connecting channels
   */
  readonly total: number

  /**
   * Channels currently available for checkout
   */
  readonly idle: number

  /**
   * Channels currently checked out
   */
  readonly leased: number

  /**
   * Connections currently being established
   */
  readonly connecting: number

  /**
   * Callers currently waiting for a channel
   */
  readonly waiting: number

  /**
   * Total connections opened by the pool
   */
  readonly created: number

  /**
   * Total managed connections closed or discarded
   */
  readonly destroyed: number

  /**
   * Total acquire attempts that timed out
   */
  readonly timeouts: number
}

/**
 * Queued caller waiting for a channel
 */
type PoolWaiter = {
  /**
   * Resolves with a channel or rejects on failure
   */
  readonly deferred: PromiseWithResolvers<Channel>

  /**
   * Monotonic expiry timestamp in milliseconds, or Infinity
   */
  readonly deadline: number

  /**
   * Optional cancellation signal, or null
   */
  readonly signal: AbortSignal | null

  /**
   * Attached abort listener, or null
   */
  onAbort: (() => void) | null

  /**
   * Whether the waiter has already settled
   */
  settled: boolean
}

/**
 * Cancellation handle for a single outbound dial
 */
type DialAbort = {
  /**
   * Combined signal passed to bootstrap.connect
   */
  readonly signal: AbortSignal

  /**
   * Whether the dial timer fired
   */
  readonly isTimedOut: () => boolean

  /**
   * Clears the dial timer and abort listeners
   */
  readonly dispose: () => void
}

/**
 * Bounded pool of reusable outbound channels
 * @class
 */
export class ChannelPool {
  /**
   * Default maximum queued waiters
   */
  public static readonly defaultMaxWaiters: number = 1024

  /**
   * Default acquire timeout in milliseconds
   */
  public static readonly defaultAcquireTimeout: number = 5000

  /**
   * Default idle timeout in milliseconds
   */
  public static readonly defaultIdleTimeout: number = 60000

  /**
   * Default drain wait timeout in milliseconds
   */
  public static readonly defaultDrainTimeout: number = 5000

  /**
   * Bootstrap used to dial outbound connections
   */
  private readonly bootstrap: Bootstrap

  /**
   * Destination address passed to bootstrap.connect
   */
  private readonly address: ConnectOptions

  /**
   * Minimum connections to retain
   */
  private readonly min: number

  /**
   * Maximum concurrent connections allowed
   */
  private readonly max: number

  /**
   * Maximum queued waiters, or 0 for unlimited
   */
  private readonly maxWaiters: number

  /**
   * Default acquire timeout in milliseconds, or 0 for none
   */
  private readonly acquireTimeout: number

  /**
   * Idle expiry in milliseconds, or 0 for none
   */
  private readonly idleTimeout: number

  /**
   * Channel health predicate
   */
  private readonly healthCheck: (channel: Channel) => boolean

  /**
   * Idle channels queued in FIFO order
   */
  private readonly idleChannels: RingQueue<Channel>

  /**
   * Monotonic idle timestamps aligned with idleChannels
   */
  private readonly idleAt: RingQueue<number>

  /**
   * Channels currently sitting in the idle queue
   */
  private readonly idleSet: Set<Channel>

  /**
   * All live channels currently owned by the pool
   */
  private readonly managed: Set<Channel>

  /**
   * Channels currently checked out to callers
   */
  private readonly leased: Set<Channel>

  /**
   * Pending acquire waiters in FIFO order
   */
  private readonly waiters: RingQueue<PoolWaiter>

  /**
   * In-flight channel close promises
   */
  private readonly closingChannels: Set<Promise<void>>

  /**
   * Aborts every in-flight dial on close or drain
   */
  private readonly closeController: AbortController

  /**
   * Bound waiter sweeper callback
   */
  private readonly onSweepWaiters: () => void

  /**
   * Bound idle sweeper callback
   */
  private readonly onSweepIdle: () => void

  /**
   * Shared timer for waiter acquire timeouts, or null
   */
  private waiterTimer: RuntimeTimeout | null

  /**
   * Monotonic timestamp the waiter timer is set for
   */
  private waiterTimerAt: number

  /**
   * Shared timer for idle connection eviction, or null
   */
  private idleTimer: RuntimeTimeout | null

  /**
   * In-flight connection dials
   */
  private connectingCount: number

  /**
   * In-flight background dials targeting queued waiters
   */
  private pendingWaiterDials: number

  /**
   * Live unsettled waiters in the queue
   */
  private activeWaiters: number

  /**
   * Total channels created
   */
  private createdCount: number

  /**
   * Total channels destroyed
   */
  private destroyedCount: number

  /**
   * Total acquire timeouts
   */
  private timeoutCount: number

  /**
   * Whether the pool has stopped accepting acquires
   */
  private closed: boolean

  /**
   * Shared close or drain completion promise, or null
   */
  private closingPromise: Promise<void> | null

  /**
   * Resolves once all leased channels finish during a drain, or null
   */
  private drainWaiter: PromiseWithResolvers<undefined> | null

  /**
   * Cancels an active drain wait early, or null
   */
  private drainCancel: (() => void) | null

  /**
   * Builds a bounded outbound channel pool
   * @param options bootstrap, target address and pool limits
   */
  public constructor(options: ChannelPoolOptions) {
    const reason = ChannelPool.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.bootstrap = options.bootstrap
    this.address = options.address
    this.min = options.min ?? 0
    this.max = options.max
    this.maxWaiters = options.maxWaiters ?? ChannelPool.defaultMaxWaiters
    this.acquireTimeout =
      options.acquireTimeout ?? ChannelPool.defaultAcquireTimeout
    this.idleTimeout = options.idleTimeout ?? ChannelPool.defaultIdleTimeout
    this.healthCheck = options.healthCheck ?? ChannelPool.defaultHealthCheck
    this.idleChannels = new RingQueue<Channel>()
    this.idleAt = new RingQueue<number>()
    this.idleSet = new Set<Channel>()
    this.managed = new Set<Channel>()
    this.leased = new Set<Channel>()
    this.waiters = new RingQueue<PoolWaiter>()
    this.closingChannels = new Set<Promise<void>>()
    this.closeController = new AbortController()
    this.waiterTimer = null
    this.waiterTimerAt = Number.POSITIVE_INFINITY
    this.idleTimer = null
    this.connectingCount = 0
    this.pendingWaiterDials = 0
    this.activeWaiters = 0
    this.createdCount = 0
    this.destroyedCount = 0
    this.timeoutCount = 0
    this.closed = false
    this.closingPromise = null
    this.drainWaiter = null
    this.drainCancel = null
    this.onSweepWaiters = (): void => {
      this.sweepWaiters()
    }
    this.onSweepIdle = (): void => {
      this.sweepIdle()
    }
  }

  /**
   * Builds a pool from the supplied options
   * @param options bootstrap, target address and pool limits
   */
  public static of(options: ChannelPoolOptions): ChannelPool {
    return new ChannelPool(options)
  }

  /**
   * Whether the pool is closed or draining
   */
  public get isClosed(): boolean {
    return this.closed
  }

  /**
   * Snapshot of live pool counters
   */
  public get stats(): ChannelPoolStats {
    return {
      total: this.managed.size + this.connectingCount,
      idle: this.idleSet.size,
      leased: this.leased.size,
      connecting: this.connectingCount,
      waiting: this.activeWaiters,
      created: this.createdCount,
      destroyed: this.destroyedCount,
      timeouts: this.timeoutCount,
    }
  }

  /**
   * Checks out a healthy idle channel, opens a new one or queues a waiter
   * @param options per-call timeout and abort signal
   */
  public acquire(options?: PoolAcquireOptions): Promise<Channel> {
    if (this.closed) {
      return Promise.reject<Channel>(new Error('Pool is closed'))
    }

    const timeout = options?.timeout ?? this.acquireTimeout
    if (!Number.isFinite(timeout) || timeout < 0) {
      return Promise.reject<Channel>(new RangeError('Timeout is invalid'))
    }

    const signal = options?.signal
    if (signal?.aborted === true) {
      return Promise.reject<Channel>(
        new Error('Acquire aborted', { cause: signal.reason }),
      )
    }

    const idle = this.takeIdle()
    if (idle !== null) {
      this.leased.add(idle)
      return Promise.resolve<Channel>(idle)
    }

    if (this.totalCount < this.max) {
      return this.dialForAcquire(timeout, signal)
    }

    if (this.maxWaiters > 0 && this.activeWaiters >= this.maxWaiters) {
      return Promise.reject<Channel>(new Error('Pool is full'))
    }

    const deferred = Promise.withResolvers<Channel>()
    const deadline =
      timeout > 0 ? performance.now() + timeout : Number.POSITIVE_INFINITY
    const waiter: PoolWaiter = {
      deferred,
      deadline,
      signal: signal ?? null,
      onAbort: null,
      settled: false,
    }

    if (signal !== undefined) {
      const onAbort = (): void => {
        if (!this.settleWaiter(waiter)) return

        deferred.reject(new Error('Acquire aborted', { cause: signal.reason }))
      }
      waiter.onAbort = onAbort
      signal.addEventListener('abort', onAbort, {
        /**
         * Fires at most once
         */
        once: true,
      })
    }

    this.waiters.push(waiter)
    this.activeWaiters += 1
    if (deadline !== Number.POSITIVE_INFINITY) {
      this.ensureWaiterTimer(deadline)
    }

    return deferred.promise
  }

  /**
   * Returns a leased channel to a queued waiter or the idle queue
   * @param channel channel previously acquired from this pool
   */
  public release(channel: Channel): void {
    if (!this.leased.delete(channel)) return

    if (this.closed) {
      this.destroyChannel(channel)
      this.notifyDrainIfIdle()
      return
    }

    if (!this.managed.has(channel)) return

    if (!this.isHealthy(channel) || this.managed.size > this.max) {
      this.destroyChannel(channel)
      this.pump()
      this.replenishMin()
      return
    }

    const waiter = this.takeWaiter()
    if (waiter !== null) {
      this.leased.add(channel)
      waiter.deferred.resolve(channel)
      return
    }

    this.pushIdle(channel)
    this.scheduleIdleSweep()
  }

  /**
   * Destroys a managed channel and triggers replenishment or waiter recovery
   * @param channel channel to remove and close
   */
  public discard(channel: Channel): void {
    const wasLeased = this.leased.delete(channel)
    const wasIdle = this.idleSet.delete(channel)
    if (!wasLeased && !wasIdle && !this.managed.has(channel)) return

    this.destroyChannel(channel)
    if (wasIdle) this.compactIdle()
    if (this.closed) {
      if (wasLeased) this.notifyDrainIfIdle()
      return
    }

    this.pump()
    this.replenishMin()
  }

  /**
   * Acquires a channel, runs the task and releases or discards afterwards
   * @param task work using the leased channel
   * @param options per-call timeout and abort signal
   */
  public async withChannel<T>(
    task: (channel: Channel) => Promise<T> | T,
    options?: PoolAcquireOptions,
  ): Promise<T> {
    const channel =
      options === undefined && !this.closed
        ? (this.borrowSync() ?? (await this.acquire()))
        : await this.acquire(options)
    try {
      return await task(channel)
    } finally {
      if (channel.isActive) this.release(channel)
      else this.discard(channel)
    }
  }

  /**
   * Opens connections concurrently up to min
   */
  public async warm(): Promise<void> {
    if (this.closed) throw new Error('Pool is closed')

    const needed = Math.max(0, this.min - this.totalCount)
    if (needed === 0) return

    const dials: Promise<undefined>[] = []
    for (let index = 0; index < needed; index++) {
      dials.push(this.dialForIdle())
    }

    await Promise.all<undefined>(dials)
  }

  /**
   * Stops new acquires, closes idle channels and waits for leased ones up to timeout
   * @param options drain timeout and abort signal
   */
  public drain(options: DrainOptions = {}): Promise<void> {
    const timeout = options.timeout ?? ChannelPool.defaultDrainTimeout
    if (!Number.isFinite(timeout) || timeout < 0) {
      return Promise.reject<never>(new RangeError('Timeout is invalid'))
    }

    if (this.closingPromise !== null) return this.closingPromise

    this.closed = true
    this.closeController.abort(new Error('Pool is closed'))
    this.stopTimers()
    this.rejectAllWaiters(new Error('Pool is closed'))
    this.closeIdleChannels()

    this.closingPromise = this.finishDrain(timeout, options.signal)
    return this.closingPromise
  }

  /**
   * Stops new acquires, rejects waiters and closes all idle and leased channels
   */
  public close(): Promise<void> {
    if (this.closingPromise !== null) {
      const cancel = this.drainCancel
      this.drainCancel = null
      cancel?.()
      return this.closingPromise
    }

    this.closed = true
    this.closeController.abort(new Error('Pool is closed'))
    this.stopTimers()
    this.rejectAllWaiters(new Error('Pool is closed'))
    this.closeAllManaged()

    this.closingPromise = this.awaitClosings()
    return this.closingPromise
  }

  /**
   * Total slots currently occupied by managed and connecting channels
   */
  private get totalCount(): number {
    return this.managed.size + this.connectingCount
  }

  /**
   * Links pool close, optional caller signal and optional timeout into one dial signal
   * @param timeout milliseconds allowed before timeout, or 0
   * @param callerSignal optional caller abort signal
   */
  private beginDial(timeout: number, callerSignal?: AbortSignal): DialAbort {
    const closeSignal = this.closeController.signal
    if (timeout === 0 && callerSignal === undefined) {
      return {
        signal: closeSignal,
        isTimedOut: (): boolean => false,
        dispose: (): void => undefined,
      }
    }

    const controller = new AbortController()
    let timedOut = false
    let timer: RuntimeTimeout | null = null
    let onCloseAbort: (() => void) | null = null
    let onCallerAbort: (() => void) | null = null

    if (closeSignal.aborted) {
      controller.abort(closeSignal.reason)
    } else if (callerSignal?.aborted === true) {
      controller.abort(callerSignal.reason)
    } else {
      onCloseAbort = (): void => {
        controller.abort(closeSignal.reason)
      }
      closeSignal.addEventListener('abort', onCloseAbort, {
        /**
         * Fires at most once
         */
        once: true,
      })

      if (callerSignal !== undefined) {
        onCallerAbort = (): void => {
          controller.abort(callerSignal.reason)
        }
        callerSignal.addEventListener('abort', onCallerAbort, {
          /**
           * Fires at most once
           */
          once: true,
        })
      }

      if (timeout > 0) {
        timer = setTimeout((): void => {
          timedOut = true
          controller.abort(new Error('Acquire timed out'))
        }, timeout)
        timer.unref()
      }
    }

    return {
      signal: controller.signal,
      isTimedOut: (): boolean => timedOut,
      dispose: (): void => {
        if (timer !== null) {
          clearTimeout(timer)
          timer = null
        }

        if (onCloseAbort !== null) {
          closeSignal.removeEventListener('abort', onCloseAbort)
          onCloseAbort = null
        }

        if (callerSignal !== undefined && onCallerAbort !== null) {
          callerSignal.removeEventListener('abort', onCallerAbort)
          onCallerAbort = null
        }
      },
    }
  }

  /**
   * Opens a connection for an explicit acquire call with optional timeout and signal
   * @param timeout milliseconds allowed before timeout, or 0
   * @param signal caller abort signal
   */
  private async dialForAcquire(
    timeout: number,
    signal: AbortSignal | undefined,
  ): Promise<Channel> {
    this.connectingCount += 1
    const dial = this.beginDial(timeout, signal)

    let channel: Channel | null = null
    let connectError: unknown = null
    try {
      channel = await this.bootstrap.connect(this.address, {
        /**
         * Cancels the dial on pool close, timeout or caller abort
         */
        signal: dial.signal,
      })
    } catch (error) {
      connectError = error
    } finally {
      dial.dispose()
      this.connectingCount -= 1
    }

    if (channel === null) {
      if (!this.closed) this.pump()
      if (this.closed) throw new Error('Pool is closed')

      if (dial.isTimedOut()) {
        this.timeoutCount += 1
        throw new Error('Acquire timed out')
      }

      if (signal?.aborted === true) {
        throw new Error('Acquire aborted', { cause: signal.reason })
      }

      throw connectError
    }

    if (this.closed) {
      this.createdCount += 1
      this.destroyedCount += 1
      this.trackClosing(channel.close())
      throw new Error('Pool is closed')
    }

    if (dial.isTimedOut()) {
      this.createdCount += 1
      this.destroyedCount += 1
      this.timeoutCount += 1
      this.trackClosing(channel.close())
      this.pump()
      throw new Error('Acquire timed out')
    }

    if (signal?.aborted === true) {
      this.createdCount += 1
      this.destroyedCount += 1
      this.trackClosing(channel.close())
      this.pump()
      throw new Error('Acquire aborted', { cause: signal.reason })
    }

    this.trackChannel(channel)
    if (!this.isHealthy(channel)) {
      this.destroyChannel(channel)
      this.pump()
      throw new Error('Channel is unhealthy')
    }

    this.leased.add(channel)
    return channel
  }

  /**
   * Opens a background connection for a queued waiter
   */
  private dialForWaiter(): void {
    this.connectingCount += 1
    this.pendingWaiterDials += 1
    void this.runWaiterDial()
  }

  /**
   * Runs one background waiter dial with timeout and close cancellation
   */
  private async runWaiterDial(): Promise<void> {
    const dial = this.beginDial(this.acquireTimeout)

    let channel: Channel | null = null
    let connectError: unknown = null
    try {
      channel = await this.bootstrap.connect(this.address, {
        /**
         * Cancels the dial on pool close or acquire timeout
         */
        signal: dial.signal,
      })
    } catch (error) {
      connectError = error
    } finally {
      dial.dispose()
      this.connectingCount -= 1
      this.pendingWaiterDials -= 1
    }

    if (channel === null) {
      if (this.closed) return

      const waiter = this.takeWaiter()
      if (waiter !== null) {
        waiter.deferred.reject(
          connectError instanceof Error
            ? connectError
            : new Error('Connection failed', { cause: connectError }),
        )
      }

      this.pump()
      return
    }

    if (this.closed) {
      this.createdCount += 1
      this.destroyedCount += 1
      this.trackClosing(channel.close())
      return
    }

    this.trackChannel(channel)
    if (!this.isHealthy(channel)) {
      this.destroyChannel(channel)
      this.pump()
      return
    }

    const waiter = this.takeWaiter()
    if (waiter !== null) {
      this.leased.add(channel)
      waiter.deferred.resolve(channel)
      return
    }

    this.pushIdle(channel)
    this.scheduleIdleSweep()
  }

  /**
   * Opens one idle connection for warm or min replenishment
   */
  private async dialForIdle(): Promise<undefined> {
    this.connectingCount += 1
    const dial = this.beginDial(this.acquireTimeout)

    let channel: Channel | null = null
    let connectError: unknown = null
    try {
      channel = await this.bootstrap.connect(this.address, {
        /**
         * Cancels the dial on pool close or acquire timeout
         */
        signal: dial.signal,
      })
    } catch (error) {
      connectError = error
    } finally {
      dial.dispose()
      this.connectingCount -= 1
    }

    if (channel === null) {
      if (!this.closed) this.pump()
      throw connectError
    }

    if (this.closed) {
      this.createdCount += 1
      this.destroyedCount += 1
      this.trackClosing(channel.close())
      return undefined
    }

    this.trackChannel(channel)
    if (!this.isHealthy(channel)) {
      this.destroyChannel(channel)
      this.pump()
      return undefined
    }

    const waiter = this.takeWaiter()
    if (waiter !== null) {
      this.leased.add(channel)
      waiter.deferred.resolve(channel)
      return undefined
    }

    this.pushIdle(channel)
    this.scheduleIdleSweep()
    return undefined
  }

  /**
   * Registers a new channel and watches its closed promise
   * @param channel newly opened channel
   */
  private trackChannel(channel: Channel): void {
    this.managed.add(channel)
    this.createdCount += 1

    void channel.closed.then((): void => {
      this.onChannelClosed(channel)
    })
  }

  /**
   * Cleans up pool accounting after a managed channel closes
   * @param channel closed channel
   */
  private onChannelClosed(channel: Channel): void {
    if (!this.managed.delete(channel)) return

    this.destroyedCount += 1
    const wasIdle = this.idleSet.delete(channel)
    const wasLeased = this.leased.delete(channel)
    if (wasIdle) this.compactIdle()

    if (this.closed) {
      if (wasLeased) this.notifyDrainIfIdle()
      return
    }

    this.pump()
    this.replenishMin()
  }

  /**
   * Removes a channel from pool tracking and closes it
   * @param channel channel to destroy
   */
  private destroyChannel(channel: Channel): void {
    this.idleSet.delete(channel)
    this.leased.delete(channel)
    if (this.managed.delete(channel)) this.destroyedCount += 1

    this.trackClosing(channel.close())
  }

  /**
   * Tracks an in-flight channel close promise for drain and close settlement
   * @param promise close completion promise
   */
  private trackClosing(promise: Promise<void>): void {
    this.closingChannels.add(promise)

    const cleanup = (): void => {
      this.closingChannels.delete(promise)
    }
    void promise.then(cleanup, cleanup)
  }

  /**
   * Synchronously borrows a healthy idle channel without allocating a Promise, or null
   */
  private borrowSync(): Channel | null {
    const idle = this.takeIdle()
    if (idle === null) return null

    this.leased.add(idle)
    return idle
  }

  /**
   * Stores an idle channel without allocating a wrapper object
   * @param channel healthy channel returning to the pool
   */
  private pushIdle(channel: Channel): void {
    this.idleSet.add(channel)
    this.idleChannels.push(channel)
    this.idleAt.push(this.idleTimeout > 0 ? performance.now() : 0)
    this.compactIdle()
  }

  /**
   * Strips closed or discarded tombstones from the idle queues
   */
  private compactIdle(): void {
    if (this.idleChannels.length <= this.idleSet.size * 2 + 16) return

    const count = this.idleChannels.length
    for (let index = 0; index < count; index++) {
      const channel = this.idleChannels.shift()
      const since = this.idleAt.shift()
      if (
        channel !== undefined &&
        since !== undefined &&
        this.idleSet.has(channel)
      ) {
        this.idleChannels.push(channel)
        this.idleAt.push(since)
      }
    }
  }

  /**
   * Pops the next healthy idle channel, discarding dead ones, or null
   */
  private takeIdle(): Channel | null {
    while (this.idleChannels.length > 0) {
      const channel = this.idleChannels.shift()
      this.idleAt.shift()
      if (channel === undefined) return null
      if (!this.idleSet.delete(channel)) continue

      if (this.isHealthy(channel)) return channel

      this.destroyChannel(channel)
    }

    return null
  }

  /**
   * Shifts the next unsettled waiter and detaches its abort hook, or null
   */
  private takeWaiter(): PoolWaiter | null {
    while (this.waiters.length > 0) {
      const waiter = this.waiters.shift()
      if (waiter === undefined) return null
      if (!this.settleWaiter(waiter)) continue

      return waiter
    }

    return null
  }

  /**
   * Marks a waiter settled and cleans up its abort listener
   * @param waiter queued waiter entry
   * @param compact whether to strip settled tombstones from the queue
   */
  private settleWaiter(waiter: PoolWaiter, compact = true): boolean {
    if (waiter.settled) return false

    waiter.settled = true
    this.activeWaiters -= 1
    if (waiter.signal !== null && waiter.onAbort !== null) {
      waiter.signal.removeEventListener('abort', waiter.onAbort)
      waiter.onAbort = null
    }

    if (this.activeWaiters === 0 && this.waiterTimer !== null) {
      clearTimeout(this.waiterTimer)
      this.waiterTimer = null
      this.waiterTimerAt = Number.POSITIVE_INFINITY
    }

    if (compact && this.waiters.length > this.activeWaiters * 2 + 16) {
      this.compactWaiters()
    }

    return true
  }

  /**
   * Strips settled tombstones from the waiter queue
   */
  private compactWaiters(): void {
    const count = this.waiters.length
    for (let index = 0; index < count; index++) {
      const waiter = this.waiters.shift()
      if (waiter !== undefined && !waiter.settled) this.waiters.push(waiter)
    }
  }

  /**
   * Rejects every pending waiter with the supplied error
   * @param error failure delivered to waiters
   */
  private rejectAllWaiters(error: Error): void {
    while (this.waiters.length > 0) {
      const waiter = this.waiters.shift()
      if (waiter === undefined) break
      if (!this.settleWaiter(waiter, false)) continue

      waiter.deferred.reject(error)
    }
  }

  /**
   * Satisfies queued waiters with idle channels or background dials
   */
  private pump(): void {
    if (this.closed) return

    while (this.activeWaiters > 0) {
      const idle = this.takeIdle()
      if (idle === null) break

      const waiter = this.takeWaiter()
      if (waiter === null) {
        this.pushIdle(idle)
        this.scheduleIdleSweep()
        return
      }

      this.leased.add(idle)
      waiter.deferred.resolve(idle)
    }

    while (
      this.activeWaiters > this.pendingWaiterDials &&
      this.totalCount < this.max
    ) {
      this.dialForWaiter()
    }
  }

  /**
   * Starts background dials to keep at least min connections alive
   */
  private replenishMin(): void {
    if (this.closed || this.min === 0) return

    while (this.totalCount < this.min) {
      void this.dialForIdle().catch((): undefined => undefined)
    }
  }

  /**
   * Ensures the shared waiter timer fires no later than deadline
   * @param deadline monotonic timestamp in milliseconds
   */
  private ensureWaiterTimer(deadline: number): void {
    if (this.waiterTimer !== null && this.waiterTimerAt <= deadline) return

    if (this.waiterTimer !== null) clearTimeout(this.waiterTimer)

    const delay = Math.max(0, Math.ceil(deadline - performance.now()))
    this.waiterTimerAt = deadline
    this.waiterTimer = setTimeout(this.onSweepWaiters, delay)
    this.waiterTimer.unref()
  }

  /**
   * Expires timed-out waiters and compacts settled entries in one pass
   */
  private sweepWaiters(): void {
    this.waiterTimer = null
    this.waiterTimerAt = Number.POSITIVE_INFINITY
    if (this.closed) return

    const now = performance.now()
    const count = this.waiters.length
    let earliest = Number.POSITIVE_INFINITY

    for (let index = 0; index < count; index++) {
      const waiter = this.waiters.shift()
      if (waiter === undefined || waiter.settled) continue

      if (waiter.deadline <= now) {
        if (this.settleWaiter(waiter, false)) {
          this.timeoutCount += 1
          waiter.deferred.reject(new Error('Acquire timed out'))
        }
        continue
      }

      if (waiter.deadline < earliest) earliest = waiter.deadline
      this.waiters.push(waiter)
    }

    if (earliest !== Number.POSITIVE_INFINITY) {
      this.ensureWaiterTimer(earliest)
    }
  }

  /**
   * Schedules the shared idle sweeper for the oldest evictable channel
   */
  private scheduleIdleSweep(): void {
    if (
      this.closed ||
      this.idleTimeout === 0 ||
      this.idleTimer !== null ||
      this.idleSet.size === 0 ||
      this.totalCount <= this.min
    ) {
      return
    }

    const oldestSince = this.peekLiveIdleSince()
    if (oldestSince < 0) return

    const delay = Math.max(
      1,
      Math.ceil(oldestSince + this.idleTimeout - performance.now()),
    )
    this.idleTimer = setTimeout(this.onSweepIdle, delay)
    this.idleTimer.unref()
  }

  /**
   * Evicts idle channels above min that exceeded idleTimeout
   */
  private sweepIdle(): void {
    this.idleTimer = null
    if (this.closed || this.idleTimeout === 0) return

    const now = performance.now()
    while (this.idleChannels.length > 0) {
      const channel = this.idleChannels.peek()
      const since = this.idleAt.peek()
      if (channel === undefined || since === undefined) break

      if (!this.idleSet.has(channel)) {
        this.idleChannels.shift()
        this.idleAt.shift()
        continue
      }

      if (this.totalCount <= this.min) break
      if (now - since < this.idleTimeout) break

      this.idleChannels.shift()
      this.idleAt.shift()
      this.destroyChannel(channel)
    }

    this.scheduleIdleSweep()
  }

  /**
   * Peeks the oldest live idle timestamp, discarding tombstones, or -1
   */
  private peekLiveIdleSince(): number {
    while (this.idleChannels.length > 0) {
      const channel = this.idleChannels.peek()
      const since = this.idleAt.peek()
      if (channel === undefined || since === undefined) return -1
      if (this.idleSet.has(channel)) return since

      this.idleChannels.shift()
      this.idleAt.shift()
    }

    return -1
  }

  /**
   * Closes every idle channel immediately
   */
  private closeIdleChannels(): void {
    while (this.idleChannels.length > 0) {
      const channel = this.idleChannels.shift()
      this.idleAt.shift()
      if (channel === undefined) break
      if (!this.idleSet.delete(channel)) continue

      this.destroyChannel(channel)
    }
  }

  /**
   * Closes all managed idle and leased channels
   */
  private closeAllManaged(): void {
    this.idleChannels.clear()
    this.idleAt.clear()
    this.idleSet.clear()
    this.leased.clear()

    const channels = [...this.managed]
    for (const channel of channels) {
      this.destroyChannel(channel)
    }
  }

  /**
   * Waits for leased channels to release within timeout, then closes leftovers
   * @param timeout milliseconds to wait for leased channels
   * @param signal optional abort signal cancelling the wait early
   */
  private async finishDrain(
    timeout: number,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    if (this.leased.size > 0 && timeout > 0 && signal?.aborted !== true) {
      const waiter = Promise.withResolvers<undefined>()
      this.drainWaiter = waiter

      const expiry = Promise.withResolvers<undefined>()
      const cancel = (): void => {
        expiry.resolve(undefined)
      }
      this.drainCancel = cancel

      const timer = setTimeout(cancel, timeout)
      timer.unref()

      if (signal !== undefined) {
        signal.addEventListener('abort', cancel, {
          /**
           * Fires at most once
           */
          once: true,
        })
      }

      try {
        await Promise.race<undefined>([waiter.promise, expiry.promise])
      } finally {
        if (this.drainWaiter === waiter) this.drainWaiter = null
        if (this.drainCancel === cancel) this.drainCancel = null
        clearTimeout(timer)
        if (signal !== undefined) {
          signal.removeEventListener('abort', cancel)
        }
      }
    }

    this.closeAllManaged()
    await this.awaitClosings()
  }

  /**
   * Resolves the active drain waiter once no leased channels remain
   */
  private notifyDrainIfIdle(): void {
    if (this.leased.size > 0 || this.drainWaiter === null) return

    const waiter = this.drainWaiter
    this.drainWaiter = null
    waiter.resolve(undefined)
  }

  /**
   * Waits for all in-flight channel closes to settle
   */
  private async awaitClosings(): Promise<void> {
    while (this.closingChannels.size > 0) {
      await Promise.allSettled<unknown>([...this.closingChannels])
    }
  }

  /**
   * Clears both shared sweeper timers
   */
  private stopTimers(): void {
    if (this.waiterTimer !== null) {
      clearTimeout(this.waiterTimer)
      this.waiterTimer = null
      this.waiterTimerAt = Number.POSITIVE_INFINITY
    }

    if (this.idleTimer !== null) {
      clearTimeout(this.idleTimer)
      this.idleTimer = null
    }
  }

  /**
   * Safely evaluates the channel health check
   * @param channel candidate channel
   */
  private isHealthy(channel: Channel): boolean {
    try {
      return this.healthCheck(channel)
    } catch {
      return false
    }
  }

  /**
   * Default health predicate requiring an active and writable channel
   */
  private static readonly defaultHealthCheck: (channel: Channel) => boolean = (
    channel: Channel,
  ): boolean => channel.isActive && channel.isWritable

  /**
   * Reason the options are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: ChannelPoolOptions): string | null {
    if (!Number.isInteger(options.max) || options.max < 1) {
      return 'Max is invalid'
    }

    const min = options.min ?? 0
    if (!Number.isInteger(min) || min < 0 || min > options.max) {
      return 'Min is invalid'
    }

    const maxWaiters = options.maxWaiters ?? ChannelPool.defaultMaxWaiters
    if (!Number.isInteger(maxWaiters) || maxWaiters < 0) {
      return 'Max waiters is invalid'
    }

    const acquireTimeout =
      options.acquireTimeout ?? ChannelPool.defaultAcquireTimeout
    if (!Number.isFinite(acquireTimeout) || acquireTimeout < 0) {
      return 'Acquire timeout is invalid'
    }

    const idleTimeout = options.idleTimeout ?? ChannelPool.defaultIdleTimeout
    if (!Number.isFinite(idleTimeout) || idleTimeout < 0) {
      return 'Idle timeout is invalid'
    }

    return null
  }
}
