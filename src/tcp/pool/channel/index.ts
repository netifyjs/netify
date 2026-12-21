import type { DrainOptions } from '../../listener/index.ts'
import type { Channel } from '../../../channel/index.ts'
import { PoolCloser } from '../closer/index.ts'
import { PoolConfig } from '../config/index.ts'
import { PoolDialer } from '../dialer/index.ts'
import { PoolIdleStore } from '../idle/index.ts'
import { PoolProvisioner } from '../provisioner/index.ts'
import { PoolWaiterQueue } from '../queue/index.ts'
import { PoolTracker } from '../tracker/index.ts'
import type { Bootstrap, ConnectOptions } from '../../client/index.ts'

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
 * Bounded pool of reusable outbound channels
 * @class
 */
export class ChannelPool {
  /**
   * Default maximum queued waiters
   */
  public static readonly defaultMaxWaiters: number =
    PoolConfig.defaultMaxWaiters

  /**
   * Default acquire timeout in milliseconds
   */
  public static readonly defaultAcquireTimeout: number =
    PoolConfig.defaultAcquireTimeout

  /**
   * Default idle timeout in milliseconds
   */
  public static readonly defaultIdleTimeout: number =
    PoolConfig.defaultIdleTimeout

  /**
   * Default drain wait timeout in milliseconds
   */
  public static readonly defaultDrainTimeout: number =
    PoolConfig.defaultDrainTimeout

  /**
   * Maximum concurrent connections allowed
   */
  private readonly max: number

  /**
   * Default acquire timeout in milliseconds, or 0 for none
   */
  private readonly acquireTimeout: number

  /**
   * Shutdown and drain coordinator
   */
  private readonly closer: PoolCloser

  /**
   * Outbound dialer with cancellation tracking
   */
  private readonly dialer: PoolDialer

  /**
   * Managed and leased channel ledger
   */
  private readonly tracker: PoolTracker

  /**
   * Idle channel store and expiry sweeper
   */
  private readonly idle: PoolIdleStore

  /**
   * Pending acquire waiter queue
   */
  private readonly waiters: PoolWaiterQueue

  /**
   * Connection provisioner for acquire, warm and recovery
   */
  private readonly provisioner: PoolProvisioner

  /**
   * Total acquire timeouts
   */
  private timeoutCount: number

  /**
   * Builds a bounded outbound channel pool
   * @param options bootstrap, target address and pool limits
   */
  public constructor(options: ChannelPoolOptions) {
    const config = PoolConfig.parse(options)
    this.max = config.max
    this.acquireTimeout = config.acquireTimeout
    this.timeoutCount = 0

    const recordTimeout = (): void => {
      this.timeoutCount += 1
    }

    this.closer = new PoolCloser()
    this.dialer = new PoolDialer(config.bootstrap, config.address)
    this.tracker = new PoolTracker(
      this.closer,
      (channel: Channel, wasLeased: boolean): void => {
        this.handleChannelClosed(channel, wasLeased)
      },
      config.healthCheck,
    )
    this.idle = new PoolIdleStore(
      config.idleTimeout,
      config.min,
      (): number => this.provisioner.totalCount,
      (channel: Channel): boolean => this.tracker.isHealthy(channel),
      (channel: Channel): void => {
        this.provisioner.destroy(channel)
      },
    )
    this.waiters = new PoolWaiterQueue(config.maxWaiters, recordTimeout)
    this.provisioner = new PoolProvisioner(
      config.min,
      config.max,
      config.acquireTimeout,
      this.closer,
      this.dialer,
      this.tracker,
      this.idle,
      this.waiters,
      recordTimeout,
    )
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
    return this.closer.isClosed
  }

  /**
   * Snapshot of live pool counters
   */
  public get stats(): ChannelPoolStats {
    return {
      total: this.provisioner.totalCount,
      idle: this.idle.size,
      leased: this.tracker.leasedCount,
      connecting: this.dialer.active,
      waiting: this.waiters.active,
      created: this.tracker.created,
      destroyed: this.tracker.destroyed,
      timeouts: this.timeoutCount,
    }
  }

  /**
   * Checks out a healthy idle channel, opens a new one or queues a waiter
   * @param options per-call timeout and abort signal
   */
  public acquire(options?: PoolAcquireOptions): Promise<Channel> {
    if (this.closer.isClosed) {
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

    const idle = this.idle.take()
    if (idle !== null) {
      this.tracker.lease(idle)
      return Promise.resolve<Channel>(idle)
    }

    if (this.provisioner.totalCount < this.max) {
      return this.provisioner.acquire(timeout, signal)
    }

    if (this.waiters.isFull) {
      return Promise.reject<Channel>(new Error('Pool is full'))
    }

    return this.waiters.enqueue(timeout, signal)
  }

  /**
   * Returns a leased channel to a queued waiter or the idle queue
   * @param channel channel previously acquired from this pool
   */
  public release(channel: Channel): void {
    if (!this.tracker.unlease(channel)) return

    if (this.closer.isClosed) {
      this.provisioner.destroy(channel)
      this.closer.notifyIfIdle(this.tracker.leasedCount)
      return
    }

    if (!this.tracker.isManaged(channel)) return

    if (
      !this.tracker.isHealthy(channel) ||
      this.tracker.managedCount > this.max
    ) {
      this.provisioner.destroy(channel)
      this.provisioner.pump()
      this.provisioner.replenish()
      return
    }

    const waiter = this.waiters.take()
    if (waiter !== null) {
      this.tracker.lease(channel)
      waiter.deferred.resolve(channel)
      return
    }

    this.idle.push(channel)
  }

  /**
   * Destroys a managed channel and triggers replenishment or waiter recovery
   * @param channel channel to remove and close
   */
  public discard(channel: Channel): void {
    const wasLeased = this.tracker.unlease(channel)
    const wasIdle = this.idle.remove(channel)
    if (!wasLeased && !wasIdle && !this.tracker.isManaged(channel)) return

    this.provisioner.destroy(channel)
    if (this.closer.isClosed) {
      if (wasLeased) this.closer.notifyIfIdle(this.tracker.leasedCount)
      return
    }

    this.provisioner.pump()
    this.provisioner.replenish()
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
      options === undefined && !this.closer.isClosed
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
  public warm(): Promise<void> {
    return this.provisioner.warm()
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

    return this.closer.drain(
      timeout,
      options.signal,
      (): void => {
        this.beginShutdown()
        this.idle.closeAll()
      },
      (): void => {
        this.closeAllManaged()
      },
      (): number => this.tracker.leasedCount,
    )
  }

  /**
   * Stops new acquires, rejects waiters and closes all idle and leased channels
   */
  public close(): Promise<void> {
    return this.closer.close((): void => {
      this.beginShutdown()
      this.closeAllManaged()
    })
  }

  /**
   * Handles pool recovery after a managed channel closes externally
   * @param channel closed channel
   * @param wasLeased whether the channel was checked out
   */
  private handleChannelClosed(channel: Channel, wasLeased: boolean): void {
    this.idle.remove(channel)
    if (this.closer.isClosed) {
      if (wasLeased) this.closer.notifyIfIdle(this.tracker.leasedCount)
      return
    }

    this.provisioner.pump()
    this.provisioner.replenish()
  }

  /**
   * Synchronously borrows a healthy idle channel without allocating a Promise, or null
   */
  private borrowSync(): Channel | null {
    const idle = this.idle.take()
    if (idle === null) return null

    this.tracker.lease(idle)
    return idle
  }

  /**
   * Aborts active dials, stops sweeper timers and rejects queued waiters
   */
  private beginShutdown(): void {
    const error = new Error('Pool is closed')
    this.dialer.abort(error)
    this.waiters.stop()
    this.idle.stop()
    this.provisioner.stop()
    this.waiters.rejectAll(error)
  }

  /**
   * Clears idle state and closes every managed channel
   */
  private closeAllManaged(): void {
    this.idle.clear()
    this.tracker.closeAll()
  }
}
