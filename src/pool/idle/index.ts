import type { Channel } from '../../channel/index.ts'
import { RingQueue } from '../../queue/index.ts'
import type { RuntimeTimeout } from '../../runtime/types/index.ts'

/**
 * FIFO idle channel store with shared idle expiry sweeping
 * @class
 */
export class PoolIdleStore {
  /**
   * Idle channels queued in FIFO order
   */
  private readonly channels: RingQueue<Channel>

  /**
   * Monotonic idle timestamps aligned with channels
   */
  private readonly timestamps: RingQueue<number>

  /**
   * Live channels currently sitting in the idle queue
   */
  private readonly members: Set<Channel>

  /**
   * Idle expiry in milliseconds, or 0 for none
   */
  private readonly idleTimeout: number

  /**
   * Minimum connections retained against idle eviction
   */
  private readonly min: number

  /**
   * Reads the current total pool slot count
   */
  private readonly totalCount: () => number

  /**
   * Checks whether a channel is fit for reuse
   */
  private readonly isHealthy: (channel: Channel) => boolean

  /**
   * Destroys an evicted or unhealthy channel
   */
  private readonly onEvict: (channel: Channel) => void

  /**
   * Bound idle sweeper callback
   */
  private readonly onSweep: () => void

  /**
   * Shared timer for idle connection eviction, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Whether idle sweeping has been stopped
   */
  private closed: boolean

  /**
   * Builds an idle channel store with optional expiry eviction
   * @param idleTimeout idle expiry in milliseconds, or 0
   * @param min minimum connections retained in the pool
   * @param totalCount reads total managed plus connecting slots
   * @param isHealthy checks channel health before checkout
   * @param onEvict destroys an evicted or unhealthy channel
   */
  public constructor(
    idleTimeout: number,
    min: number,
    totalCount: () => number,
    isHealthy: (channel: Channel) => boolean,
    onEvict: (channel: Channel) => void,
  ) {
    this.channels = new RingQueue<Channel>()
    this.timestamps = new RingQueue<number>()
    this.members = new Set<Channel>()
    this.idleTimeout = idleTimeout
    this.min = min
    this.totalCount = totalCount
    this.isHealthy = isHealthy
    this.onEvict = onEvict
    this.timer = null
    this.closed = false
    this.onSweep = (): void => {
      this.sweep()
    }
  }

  /**
   * Count of live channels waiting in the idle store
   */
  public get size(): number {
    return this.members.size
  }

  /**
   * Underlying idle channel ring queue
   */
  public get queue(): RingQueue<Channel> {
    return this.channels
  }

  /**
   * Underlying idle timestamp ring queue
   */
  public get times(): RingQueue<number> {
    return this.timestamps
  }

  /**
   * Stores a healthy idle channel and schedules expiry sweeping
   * @param channel healthy channel returning to the pool
   */
  public push(channel: Channel): void {
    this.members.add(channel)
    this.channels.push(channel)
    this.timestamps.push(this.idleTimeout > 0 ? performance.now() : 0)
    this.compact()
    this.scheduleSweep()
  }

  /**
   * Pops the next healthy idle channel, discarding dead ones, or null
   */
  public take(): Channel | null {
    while (this.channels.length > 0) {
      const channel = this.channels.shift()
      this.timestamps.shift()
      if (channel === undefined) return null
      if (!this.members.delete(channel)) continue

      if (this.isHealthy(channel)) return channel

      this.onEvict(channel)
    }

    return null
  }

  /**
   * Removes a channel from live membership without compacting
   * @param channel channel being destroyed
   */
  public delete(channel: Channel): void {
    this.members.delete(channel)
  }

  /**
   * Removes a channel from live membership and compacts tombstones if needed
   * @param channel channel closed or discarded
   */
  public remove(channel: Channel): boolean {
    const removed = this.members.delete(channel)
    if (removed) this.compact()

    return removed
  }

  /**
   * Evicts every idle channel immediately
   */
  public closeAll(): void {
    while (this.channels.length > 0) {
      const channel = this.channels.shift()
      this.timestamps.shift()
      if (channel === undefined) break
      if (!this.members.delete(channel)) continue

      this.onEvict(channel)
    }
  }

  /**
   * Clears all queues and membership state
   */
  public clear(): void {
    this.channels.clear()
    this.timestamps.clear()
    this.members.clear()
  }

  /**
   * Stops the shared idle sweeper timer
   */
  public stop(): void {
    this.closed = true
    if (this.timer !== null) {
      clearTimeout(this.timer)
      this.timer = null
    }
  }

  /**
   * Strips closed or discarded tombstones from the idle queues
   */
  private compact(): void {
    if (this.channels.length <= this.members.size * 2 + 16) return

    const count = this.channels.length
    for (let index = 0; index < count; index++) {
      const channel = this.channels.shift()
      const since = this.timestamps.shift()
      if (
        channel !== undefined &&
        since !== undefined &&
        this.members.has(channel)
      ) {
        this.channels.push(channel)
        this.timestamps.push(since)
      }
    }
  }

  /**
   * Schedules the shared idle sweeper for the oldest evictable channel
   */
  private scheduleSweep(): void {
    if (
      this.closed ||
      this.idleTimeout === 0 ||
      this.timer !== null ||
      this.members.size === 0 ||
      this.totalCount() <= this.min
    ) {
      return
    }

    const oldestSince = this.peekLiveSince()
    if (oldestSince < 0) return

    const delay = Math.max(
      1,
      Math.ceil(oldestSince + this.idleTimeout - performance.now()),
    )
    this.timer = setTimeout(this.onSweep, delay)
    this.timer.unref()
  }

  /**
   * Evicts idle channels above min that exceeded idleTimeout
   */
  private sweep(): void {
    this.timer = null
    if (this.closed || this.idleTimeout === 0) return

    const now = performance.now()
    while (this.channels.length > 0) {
      const channel = this.channels.peek()
      const since = this.timestamps.peek()
      if (channel === undefined || since === undefined) break

      if (!this.members.has(channel)) {
        this.channels.shift()
        this.timestamps.shift()
        continue
      }

      if (this.totalCount() <= this.min) break
      if (now - since < this.idleTimeout) break

      this.channels.shift()
      this.timestamps.shift()
      this.members.delete(channel)
      this.onEvict(channel)
    }

    this.scheduleSweep()
  }

  /**
   * Peeks the oldest live idle timestamp, discarding tombstones, or -1
   */
  private peekLiveSince(): number {
    while (this.channels.length > 0) {
      const channel = this.channels.peek()
      const since = this.timestamps.peek()
      if (channel === undefined || since === undefined) return -1
      if (this.members.has(channel)) return since

      this.channels.shift()
      this.timestamps.shift()
    }

    return -1
  }
}
