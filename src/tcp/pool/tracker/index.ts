import type { Channel } from '../../../channel/index.ts'
import type { PoolCloser } from '../closer/index.ts'

/**
 * Tracks managed and leased channels, health checks and lifecycle counters
 * @class
 */
export class PoolTracker {
  /**
   * Default health predicate requiring an active and writable channel
   */
  private static readonly defaultHealthCheck: (channel: Channel) => boolean = (
    channel: Channel,
  ): boolean => channel.isActive && channel.isWritable

  /**
   * All live channels currently owned by the pool
   */
  private readonly managed: Set<Channel>

  /**
   * Channels currently checked out to callers
   */
  private readonly leased: Set<Channel>

  /**
   * Channel health predicate
   */
  private readonly healthCheck: (channel: Channel) => boolean

  /**
   * Shutdown coordinator tracking channel close promises
   */
  private readonly closer: PoolCloser

  /**
   * Notifies the pool after a managed channel closes externally
   */
  private readonly onClosed: (channel: Channel, wasLeased: boolean) => void

  /**
   * Total channels created
   */
  private createdCount: number

  /**
   * Total channels destroyed
   */
  private destroyedCount: number

  /**
   * Builds a channel tracker for a pool
   * @param closer shutdown coordinator for close promises
   * @param onClosed callback invoked after a managed channel closes
   * @param healthCheck optional custom health predicate
   */
  public constructor(
    closer: PoolCloser,
    onClosed: (channel: Channel, wasLeased: boolean) => void,
    healthCheck: ((channel: Channel) => boolean) | undefined,
  ) {
    this.managed = new Set<Channel>()
    this.leased = new Set<Channel>()
    this.closer = closer
    this.onClosed = onClosed
    this.healthCheck = healthCheck ?? PoolTracker.defaultHealthCheck
    this.createdCount = 0
    this.destroyedCount = 0
  }

  /**
   * Count of live managed channels
   */
  public get managedCount(): number {
    return this.managed.size
  }

  /**
   * Count of currently checked-out channels
   */
  public get leasedCount(): number {
    return this.leased.size
  }

  /**
   * Total channels created by the pool
   */
  public get created(): number {
    return this.createdCount
  }

  /**
   * Total channels destroyed or discarded
   */
  public get destroyed(): number {
    return this.destroyedCount
  }

  /**
   * Whether the channel is currently managed by the pool
   * @param channel candidate channel
   */
  public isManaged(channel: Channel): boolean {
    return this.managed.has(channel)
  }

  /**
   * Safely evaluates the channel health check
   * @param channel candidate channel
   */
  public isHealthy(channel: Channel): boolean {
    try {
      return this.healthCheck(channel)
    } catch {
      return false
    }
  }

  /**
   * Marks a channel as checked out to a caller
   * @param channel channel being leased
   */
  public lease(channel: Channel): void {
    this.leased.add(channel)
  }

  /**
   * Removes a channel from the leased set
   * @param channel channel being returned or discarded
   */
  public unlease(channel: Channel): boolean {
    return this.leased.delete(channel)
  }

  /**
   * Registers a new channel and watches its closed promise
   * @param channel newly opened channel
   */
  public track(channel: Channel): void {
    this.managed.add(channel)
    this.createdCount += 1

    void channel.closed.then((): void => {
      this.onChannelClosed(channel)
    })
  }

  /**
   * Removes a channel from tracking and closes it
   * @param channel channel to destroy
   */
  public destroy(channel: Channel): void {
    this.leased.delete(channel)
    if (this.managed.delete(channel)) this.destroyedCount += 1

    this.closer.track(channel.close())
  }

  /**
   * Accounts for and closes a newly dialled channel that cannot be admitted
   * @param channel freshly connected channel to discard
   */
  public discardNew(channel: Channel): void {
    this.createdCount += 1
    this.destroyedCount += 1
    this.closer.track(channel.close())
  }

  /**
   * Closes every managed channel and clears leased tracking
   */
  public closeAll(): void {
    this.leased.clear()

    const channels = [...this.managed]
    for (const channel of channels) {
      this.destroy(channel)
    }
  }

  /**
   * Cleans up pool accounting after a managed channel closes
   * @param channel closed channel
   */
  private onChannelClosed(channel: Channel): void {
    if (!this.managed.delete(channel)) return

    this.destroyedCount += 1
    const wasLeased = this.leased.delete(channel)
    this.onClosed(channel, wasLeased)
  }
}
