import { ByteBuf } from '../../buffer/index.ts'
import type { Channel } from '../index.ts'

/**
 * Filter for group operations, return true to include a channel
 */
export type ChannelMatcher = (channel: Channel) => boolean

/**
 * One entry in GroupResult.failed
 */
export type GroupFailure = {
  /**
   * Which channel it went wrong on
   */
  readonly channel: Channel

  /**
   * Whatever that channel rejected with
   */
  readonly error: unknown
}

/**
 * What came back from a group operation, split by outcome
 */
export type GroupResult = {
  /**
   * Channels where it worked
   */
  readonly succeeded: readonly Channel[]

  /**
   * Channels where it didn't, each with its error
   */
  readonly failed: readonly GroupFailure[]
}

/**
 * Handy for chat rooms and broadcasts, closed channels drop out on their own
 * @class
 */
export class ChannelGroup implements Iterable<Channel> {
  /**
   * Current members
   */
  private readonly channels: Set<Channel>

  /**
   * Starts empty
   */
  public constructor() {
    this.channels = new Set<Channel>()
  }

  /**
   * The default matcher, includes everyone
   */
  public static all(): ChannelMatcher {
    return (): boolean => true
  }

  /**
   * Everyone apart from one, like the sender of a chat message
   * @param excluded channel to leave out
   */
  public static except(excluded: Channel): ChannelMatcher {
    return (channel: Channel): boolean => channel !== excluded
  }

  /**
   * How many channels are in here right now
   */
  public get size(): number {
    return this.channels.size
  }

  /**
   * Lets you for-of over the members
   */
  public [Symbol.iterator](): Iterator<Channel> {
    return this.channels.values()
  }

  /**
   * Adding twice is harmless, and the channel leaves by itself on close
   * @param channel one to include
   */
  public add(channel: Channel): this {
    if (this.channels.has(channel)) return this
    this.channels.add(channel)

    void channel.closed.then((): void => {
      this.channels.delete(channel)
    })
    return this
  }

  /**
   * Takes it out early without closing it, false if it wasn't there
   * @param channel one to drop
   */
  public remove(channel: Channel): boolean {
    return this.channels.delete(channel)
  }

  /**
   * True while the channel is still a member
   * @param channel one to look for
   */
  public has(channel: Channel): boolean {
    return this.channels.has(channel)
  }

  /**
   * Linear scan over the members, null if nobody has that id
   * @param id the channel's numeric id
   */
  public find(id: number): Channel | null {
    for (const channel of this.channels) {
      if (channel.id === id) return channel
    }

    return null
  }

  /**
   * Queues the message on each channel without flushing
   * @param message what to send, ByteBufs get duplicated per channel
   * @param matcher who to send to, everyone by default
   */
  public write(
    message: unknown,
    matcher: ChannelMatcher = ChannelGroup.all(),
  ): Promise<GroupResult> {
    return this.each(matcher, (channel: Channel): Promise<void> =>
      channel.write(ChannelGroup.share(message)),
    )
  }

  /**
   * Pushes out whatever earlier writes queued
   * @param matcher who to flush, everyone by default
   */
  public flush(
    matcher: ChannelMatcher = ChannelGroup.all(),
  ): Promise<GroupResult> {
    return this.each(matcher, (channel: Channel): Promise<void> =>
      channel.flush(),
    )
  }

  /**
   * The usual way to send to a group, each message goes through every pipeline
   * @param message what to send, ByteBufs get duplicated per channel
   * @param matcher who to send to, everyone by default
   */
  public writeAndFlush(
    message: unknown,
    matcher: ChannelMatcher = ChannelGroup.all(),
  ): Promise<GroupResult> {
    return this.each(matcher, (channel: Channel): Promise<void> =>
      channel.writeAndFlush(ChannelGroup.share(message)),
    )
  }

  /**
   * Sends the same bytes to every matching channel without making any promises, for game ticks
   * @param bytes already encoded
   * @param matcher which channels, all of them by default
   */
  public broadcastSync(
    bytes: Uint8Array | ByteBuf,
    matcher: ChannelMatcher | null = null,
  ): number {
    const shared = bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes

    let count = 0
    for (const channel of this.channels) {
      if (matcher !== null && !matcher(channel)) continue
      channel.writeAndFlushEncodedSync(shared)
      count += 1
    }

    return count
  }

  /**
   * Faster fan-out for bytes you've already encoded, pipelines are skipped
   * @param bytes ready to go on the wire as they are
   * @param matcher who to send to, everyone by default
   */
  public broadcast(
    bytes: Uint8Array | ByteBuf,
    matcher: ChannelMatcher = ChannelGroup.all(),
  ): Promise<GroupResult> {
    const shared = bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes

    return this.each(matcher, (channel: Channel): Promise<void> =>
      channel.writeAndFlushEncoded(shared),
    )
  }

  /**
   * Closed channels also leave the group on their own
   * @param matcher who to close, everyone by default
   */
  public close(
    matcher: ChannelMatcher = ChannelGroup.all(),
  ): Promise<GroupResult> {
    return this.each(matcher, (channel: Channel): Promise<void> =>
      channel.close(),
    )
  }

  /**
   * Duplicates ByteBufs so one channel reading doesn't move another's index
   * @param message anything, only ByteBufs get copied
   */
  private static share(message: unknown): unknown {
    return message instanceof ByteBuf ? message.duplicate() : message
  }

  /**
   * Snapshot taken up front so closes mid-loop don't upset iteration
   * @param matcher filter to apply
   */
  private matching(matcher: ChannelMatcher): Channel[] {
    return [...this.channels].filter(matcher)
  }

  /**
   * Runs the operation everywhere at once and sorts the outcomes
   * @param matcher filter to apply
   * @param operation what to do to each channel
   */
  private async each(
    matcher: ChannelMatcher,
    operation: (channel: Channel) => Promise<void>,
  ): Promise<GroupResult> {
    const channels = this.matching(matcher)

    const outcomes = await Promise.allSettled(channels.map(operation))
    const succeeded: Channel[] = []
    const failed: GroupFailure[] = []
    outcomes.forEach(
      (outcome: PromiseSettledResult<void>, index: number): void => {
        const channel = channels[index]
        if (channel === undefined) return
        if (outcome.status === 'fulfilled') succeeded.push(channel)
        else failed.push({ channel, error: outcome.reason })
      },
    )
    return { succeeded, failed }
  }
}
