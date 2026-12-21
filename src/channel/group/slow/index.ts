import type { Channel } from '../../connection/index.ts'

/**
 * Settings for handling channels whose outbound queue is full
 */
export type SlowConsumerOptions = {
  /**
   * Strategy for an unwritable channel
   */
  readonly policy: SlowConsumerPolicy

  /**
   * Consecutive drops before closing, zero for no limit
   */
  readonly maxDrops?: number

  /**
   * Hook called after a drop or slow close
   */
  readonly onSlow?: (
    channel: Channel,
    action: 'drop' | 'close',
    drops: number,
  ) => void
}

/**
 * How a group or gateway handles an unwritable channel
 */
export type SlowConsumerPolicy = 'queue' | 'drop' | 'close'

/**
 * Enforces drop or close policies for backed-up channels
 * @class
 */
export class SlowConsumerGuard {
  /**
   * Active policy once queueing is ruled out
   */
  private readonly policy: 'drop' | 'close'

  /**
   * Consecutive drops that trigger a close, or zero
   */
  private readonly maxDrops: number

  /**
   * Hook told about drops and closes, or null
   */
  private readonly onSlow:
    ((channel: Channel, action: 'drop' | 'close', drops: number) => void) | null

  /**
   * Consecutive drops per unwritable channel, or null
   */
  private drops: Map<Channel, number> | null

  /**
   * Sole tracked channel while drops holds one entry, or null
   */
  private single: Channel | null

  /**
   * Total frames dropped across channels
   */
  private droppedCount: number

  /**
   * Total channels closed for falling behind
   */
  private closedCount: number

  /**
   * @param policy active non-queue policy
   * @param maxDrops drop streak cap, or zero
   * @param onSlow callback for drops and closes, or null
   */
  private constructor(
    policy: 'drop' | 'close',
    maxDrops: number,
    onSlow:
      | ((channel: Channel, action: 'drop' | 'close', drops: number) => void)
      | null,
  ) {
    this.policy = policy
    this.maxDrops = maxDrops
    this.onSlow = onSlow
    this.drops = null
    this.single = null
    this.droppedCount = 0
    this.closedCount = 0
  }

  /**
   * Builds a guard for drop or close policies, or null
   * @param options caller settings, or undefined
   */
  public static from(
    options: SlowConsumerOptions | undefined,
  ): SlowConsumerGuard | null {
    if (options === undefined) return null

    const reason = SlowConsumerGuard.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    if (options.policy === 'queue') return null

    return new SlowConsumerGuard(
      options.policy,
      options.maxDrops ?? 0,
      options.onSlow ?? null,
    )
  }

  /**
   * Why the slow consumer settings are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: SlowConsumerOptions): string | null {
    const policy: string = options.policy
    if (policy !== 'queue' && policy !== 'drop' && policy !== 'close') {
      return 'Slow consumer policy is invalid'
    }

    const maxDrops = options.maxDrops ?? 0
    if (!Number.isInteger(maxDrops) || maxDrops < 0) {
      return 'Drop limit is invalid'
    }

    return null
  }

  /**
   * Total frames dropped for slow channels
   */
  public get dropped(): number {
    return this.droppedCount
  }

  /**
   * Total channels closed for being slow
   */
  public get closed(): number {
    return this.closedCount
  }

  /**
   * Whether any channel currently holds a non-zero drop streak
   */
  public get hasTracked(): boolean {
    return this.drops !== null && this.drops.size > 0
  }

  /**
   * Whether a channel currently holds a non-zero drop streak
   * @param channel candidate connection
   */
  public isTracked(channel: Channel): boolean {
    const drops = this.drops
    if (drops === null || drops.size === 0) return false
    if (this.single !== null) return channel === this.single

    return drops.has(channel)
  }

  /**
   * Decides whether a frame can go to a channel and acts if it is backed up
   * @param channel target connection
   * @param detach removes the channel before closing
   */
  public check(channel: Channel, detach: (channel: Channel) => void): boolean {
    if (!channel.isActive) {
      this.forget(channel)
      detach(channel)
      return false
    }

    if (channel.isWritable) {
      this.forget(channel)
      return true
    }

    if (this.policy === 'close') {
      this.forget(channel)
      detach(channel)
      this.closedCount += 1
      this.notify(channel, 'close', 1)
      void channel.close()
      return false
    }

    this.droppedCount += 1
    if (this.maxDrops === 0 && this.onSlow === null) return false

    const count = (this.drops?.get(channel) ?? 0) + 1
    if (this.maxDrops > 0 && count >= this.maxDrops) {
      this.forget(channel)
      detach(channel)
      this.closedCount += 1
      this.notify(channel, 'close', count)
      void channel.close()
      return false
    }

    this.drops ??= new Map<Channel, number>()
    this.drops.set(channel, count)
    this.single = this.drops.size === 1 ? channel : null
    if (count === 1) this.watchDrain(channel)

    this.notify(channel, 'drop', count)
    return false
  }

  /**
   * Clears drop tracking for a channel that left
   * @param channel removed or closed connection
   */
  public forget(channel: Channel): void {
    if (this.drops?.delete(channel) !== true) return

    this.single =
      this.drops.size === 1 ? (this.drops.keys().next().value ?? null) : null
  }

  /**
   * Clears all tracked drop streaks
   */
  public clear(): void {
    this.drops?.clear()
    this.single = null
  }

  /**
   * Clears a channel's drop streak once its outbound buffer drains
   * @param channel backed-up connection
   */
  private watchDrain(channel: Channel): void {
    const candidate: { readonly writable?: () => Promise<void> } = channel
    if (typeof candidate.writable !== 'function') return

    const reset = (): void => {
      if (channel.isWritable || !channel.isActive) {
        this.forget(channel)
      } else if (this.drops?.has(channel) === true) {
        this.watchDrain(channel)
      }
    }
    void candidate.writable().then(reset, reset)
  }

  /**
   * Calls the slow hook safely
   * @param channel slow connection
   * @param action policy action taken
   * @param drops consecutive drops counted
   */
  private notify(
    channel: Channel,
    action: 'drop' | 'close',
    drops: number,
  ): void {
    if (this.onSlow === null) return

    try {
      this.onSlow(channel, action, drops)
    } catch {
      return
    }
  }
}
