import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import { ByteBuf } from '../../../buffer/bytes/index.ts'
import type { Channel } from '../../connection/index.ts'
import { SlowConsumerGuard, type SlowConsumerOptions } from '../slow/index.ts'

/**
 * Picks which channels in a group something goes to
 */
export type ChannelMatcher = (channel: Channel) => boolean

/**
 * Settings for a channel group
 */
export type ChannelGroupOptions = {
  /**
   * Backpressure policy for unwritable members
   */
  readonly slowConsumer?: SlowConsumerOptions
}

/**
 * A set of channels you can write to, broadcast to or close together
 * @class
 */
export class ChannelGroup implements Iterable<Channel> {
  /**
   * The members
   */
  private readonly channels: Set<Channel>

  /**
   * Channels that already have a close listener attached
   */
  private readonly watched: WeakSet<Channel>

  /**
   * Policy guard for unwritable members, or null
   */
  private readonly slow: SlowConsumerGuard | null

  /**
   * Bound removal callback for slow closes
   */
  private readonly detach: (channel: Channel) => void

  /**
   * Flat member snapshot rebuilt after changes, or null
   */
  private list: Channel[] | null

  /**
   * Starts empty
   * @param options group settings
   */
  public constructor(options: ChannelGroupOptions = {}) {
    this.channels = new Set<Channel>()
    this.watched = new WeakSet<Channel>()
    this.slow = SlowConsumerGuard.from(options.slowConsumer)
    this.detach = (channel: Channel): void => {
      this.remove(channel)
    }
    this.list = null
  }

  /**
   * Matches every channel but one
   * @param excluded the one to leave out
   */
  public static except(excluded: Channel): ChannelMatcher {
    return (channel: Channel): boolean => channel !== excluded
  }

  /**
   * How many members there are
   */
  public get size(): number {
    return this.channels.size
  }

  /**
   * Frames dropped for unwritable members
   */
  public get dropped(): number {
    return this.slow?.dropped ?? 0
  }

  /**
   * Members closed for being unwritable
   */
  public get closedSlow(): number {
    return this.slow?.closed ?? 0
  }

  /**
   * Walks the members
   */
  public [Symbol.iterator](): Iterator<Channel> {
    return this.channels.values()
  }

  /**
   * Adds a channel, which leaves again once it closes
   * @param channel the channel
   */
  public add(channel: Channel): this {
    if (!channel.isOpen || this.channels.has(channel)) return this

    this.channels.add(channel)
    this.list = null
    if (!this.watched.has(channel)) {
      this.watched.add(channel)
      void channel.closed.then((): void => {
        if (this.channels.delete(channel)) this.list = null
        this.slow?.forget(channel)
      })
    }

    return this
  }

  /**
   * Takes a channel out, true if it was in
   * @param channel the channel
   */
  public remove(channel: Channel): boolean {
    if (!this.channels.delete(channel)) return false

    this.list = null
    this.slow?.forget(channel)
    return true
  }

  /**
   * Whether a channel is in
   * @param channel the channel
   */
  public has(channel: Channel): boolean {
    return this.channels.has(channel)
  }

  /**
   * Writes a message through each member's pipeline and flushes
   * @param message what to send, buffers are shared without copying
   * @param matcher which members, or every one
   */
  public writeAndFlush(
    message: unknown,
    matcher: ChannelMatcher | null = null,
  ): void {
    if (this.channels.size === 0) return

    const list = this.snapshot()
    const isBuf = message instanceof ByteBuf
    const slow = this.slow
    let shared: Uint8Array | null = null
    if (slow === null) {
      for (const channel of list) {
        if (matcher !== null && !matcher(channel)) continue

        if (isBuf && channel.pipeline.writesToSocket) {
          shared ??= ChannelGroup.bytesOf(message)
          if (channel.pipeline.flushesToSocket) channel.sendShared(shared)
          else channel.writeAndFlush(shared)
        } else {
          channel.writeAndFlush(isBuf ? message.duplicate() : message)
        }
      }

      return
    }

    let checkSlow = slow.hasTracked
    for (const channel of list) {
      if (matcher !== null && !matcher(channel)) continue
      if (!channel.isWritable || (checkSlow && slow.isTracked(channel))) {
        const allowed = slow.check(channel, this.detach)
        checkSlow = slow.hasTracked
        if (!allowed) continue
      }

      if (isBuf && channel.pipeline.writesToSocket) {
        shared ??= ChannelGroup.bytesOf(message)
        if (channel.pipeline.flushesToSocket) channel.sendShared(shared)
        else channel.writeAndFlush(shared)
      } else {
        channel.writeAndFlush(isBuf ? message.duplicate() : message)
      }
    }
  }

  /**
   * Sends bytes encoded once straight to each member's socket and says how many it went to
   * @param bytes whole frames
   * @param matcher which members, or every one
   */
  public broadcast(
    bytes: Uint8Array | ByteBuf,
    matcher: ChannelMatcher | null = null,
  ): number {
    if (this.channels.size === 0) return 0

    const list = this.snapshot()
    const slow = this.slow
    if (slow === null) {
      if (matcher === null) {
        const shared = ChannelGroup.bytesOf(bytes)
        for (const channel of list) channel.sendShared(shared)
        return list.length
      }

      let shared: Uint8Array | null = null
      let count = 0
      for (const channel of list) {
        if (!matcher(channel)) continue

        shared ??= ChannelGroup.bytesOf(bytes)
        channel.sendShared(shared)
        count += 1
      }

      return count
    }

    let shared: Uint8Array | null = null
    let count = 0
    let checkSlow = slow.hasTracked
    for (const channel of list) {
      if (matcher !== null && !matcher(channel)) continue
      if (!channel.isWritable || (checkSlow && slow.isTracked(channel))) {
        const allowed = slow.check(channel, this.detach)
        checkSlow = slow.hasTracked
        if (!allowed) continue
      }

      shared ??= ChannelGroup.bytesOf(bytes)
      channel.sendShared(shared)
      count += 1
    }

    return count
  }

  /**
   * Sends bytes straight to every member except one and says how many got them
   * @param bytes whole frames
   * @param excluded channel to skip
   */
  public broadcastExcept(
    bytes: Uint8Array | ByteBuf,
    excluded: Channel,
  ): number {
    if (this.channels.size === 0) return 0
    if (this.channels.size === 1 && this.channels.has(excluded)) return 0

    const list = this.snapshot()
    const slow = this.slow
    if (slow === null) {
      const shared = ChannelGroup.bytesOf(bytes)
      let count = 0
      for (const channel of list) {
        if (channel === excluded) continue

        channel.sendShared(shared)
        count += 1
      }

      return count
    }

    let shared: Uint8Array | null = null
    let count = 0
    let checkSlow = slow.hasTracked
    for (const channel of list) {
      if (channel === excluded) continue
      if (!channel.isWritable || (checkSlow && slow.isTracked(channel))) {
        const allowed = slow.check(channel, this.detach)
        checkSlow = slow.hasTracked
        if (!allowed) continue
      }

      shared ??= ChannelGroup.bytesOf(bytes)
      channel.sendShared(shared)
      count += 1
    }

    return count
  }

  /**
   * Sends bytes straight to active members matching a predicate and says how many got them
   * @param bytes whole frames
   * @param predicate picks which members get them
   */
  public broadcastWhere(
    bytes: Uint8Array | ByteBuf,
    predicate: ChannelMatcher,
  ): number {
    if (this.channels.size === 0) return 0

    const list = this.snapshot()
    const slow = this.slow
    let shared: Uint8Array | null = null
    let count = 0
    if (slow === null) {
      for (const channel of list) {
        if (!channel.isActive || !predicate(channel)) continue

        shared ??= ChannelGroup.bytesOf(bytes)
        channel.sendShared(shared)
        count += 1
      }

      return count
    }

    let checkSlow = slow.hasTracked
    for (const channel of list) {
      if (!channel.isActive || !predicate(channel)) continue
      if (!channel.isWritable || (checkSlow && slow.isTracked(channel))) {
        const allowed = slow.check(channel, this.detach)
        checkSlow = slow.hasTracked
        if (!allowed) continue
      }

      shared ??= ChannelGroup.bytesOf(bytes)
      channel.sendShared(shared)
      count += 1
    }

    return count
  }

  /**
   * Extracts raw bytes to broadcast, copying a pooled buffer that shares backing memory
   * @param bytes whole frames
   */
  private static bytesOf(bytes: Uint8Array | ByteBuf): Uint8Array {
    if (!(bytes instanceof ByteBuf)) return bytes

    const view = bytes.toUint8Array()
    return bytes.sharesBacking ? RuntimeBytesHelper.copyOf(view) : view
  }

  /**
   * Cached member array, rebuilt once after membership changes
   */
  private snapshot(): readonly Channel[] {
    if (this.list !== null) return this.list

    this.list = Array.from(this.channels)
    return this.list
  }

  /**
   * Closes members and settles once they're all closed
   * @param matcher which members, or every one
   */
  public async close(matcher: ChannelMatcher | null = null): Promise<void> {
    const closing: Promise<void>[] = []

    for (const channel of this.channels) {
      if (matcher === null || matcher(channel)) closing.push(channel.close())
    }

    await Promise.all(closing)
  }
}
