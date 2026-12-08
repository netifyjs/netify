import { ByteBuf } from '../../buffer/index.ts'
import type { Channel } from '../index.ts'

/**
 * Picks which channels in a group something goes to
 */
export type ChannelMatcher = (channel: Channel) => boolean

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
   * Starts empty
   */
  public constructor() {
    this.channels = new Set<Channel>()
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
    if (this.channels.has(channel)) return this

    this.channels.add(channel)
    void channel.closed.then((): void => {
      this.channels.delete(channel)
    })
    return this
  }

  /**
   * Takes a channel out, true if it was in
   * @param channel the channel
   */
  public remove(channel: Channel): boolean {
    return this.channels.delete(channel)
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
    for (const channel of this.channels) {
      if (matcher !== null && !matcher(channel)) continue

      channel.writeAndFlush(
        message instanceof ByteBuf ? message.duplicate() : message,
      )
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
    const shared = bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes
    if (matcher === null) {
      for (const channel of this.channels) channel.send(shared)
      return this.channels.size
    }

    let count = 0
    for (const channel of this.channels) {
      if (!matcher(channel)) continue

      channel.send(shared)
      count += 1
    }

    return count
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
