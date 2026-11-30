import { ByteBuf } from '../../buffer/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { ShardLink } from '../link/index.ts'

/**
 * One publish as it crosses the link
 */
type Publication = readonly [topic: string, bytes: Uint8Array]

/**
 * Counts since the gateway was made
 */
export type GatewayStats = {
  /**
   * Topics with local subscribers
   */
  readonly topics: number

  /**
   * Subscribed local channels
   */
  readonly channels: number

  /**
   * Publishes made on this shard
   */
  readonly published: number

  /**
   * Frames written to local channels
   */
  readonly delivered: number
}

/**
 * Topics whose subscribers can live on any shard
 * @class
 */
export class Gateway {
  /**
   * Link topic that carries publishes
   */
  public static readonly topic: string = 'netify:publish'

  /**
   * Carries publishes to the other shards
   */
  private readonly link: ShardLink

  /**
   * This shard's subscribers, by topic
   */
  private readonly topics: Map<string, Set<Channel>>

  /**
   * Topics each open channel is on
   */
  private readonly channels: Map<Channel, Set<string>>

  /**
   * Channels written to since the last flush
   */
  private readonly touched: Set<Channel>

  /**
   * Flushes every touched channel once, bound for queueMicrotask
   */
  private readonly flusher: () => void

  /**
   * Closed yet
   */
  private closed: boolean

  /**
   * Publishes made here
   */
  private published: number

  /**
   * Frames written to local channels
   */
  private delivered: number

  /**
   * Listens for publishes from other shards
   * @param link the shard's link
   */
  public constructor(link: ShardLink) {
    if (link.listens(Gateway.topic)) {
      throw new Error('Link already has a gateway')
    }

    this.link = link
    this.topics = new Map<string, Set<Channel>>()
    this.channels = new Map<Channel, Set<string>>()
    this.touched = new Set<Channel>()
    this.flusher = (): void => {
      for (const channel of this.touched) channel.flushEncoded()
      this.touched.clear()
    }

    this.closed = false
    this.published = 0
    this.delivered = 0
    link.on(Gateway.topic, (data: unknown): void => {
      const [topic, bytes] = data as Publication
      this.deliver(topic, bytes)
    })
  }

  /**
   * Adds a local channel to a topic
   * @param channel a connection on this shard
   * @param topic any name, like a zone id
   */
  public subscribe(channel: Channel, topic: string): void {
    const joined = this.channels.get(channel) ?? this.watch(channel)
    if (joined.has(topic)) return

    joined.add(topic)

    const members = this.topics.get(topic)
    if (members === undefined) {
      this.topics.set(topic, new Set<Channel>([channel]))
      return
    }

    members.add(channel)
  }

  /**
   * Takes a channel off a topic, false if it wasn't on it
   * @param channel a connection on this shard
   * @param topic the topic
   */
  public unsubscribe(channel: Channel, topic: string): boolean {
    const removed = this.channels.get(channel)?.delete(topic) ?? false
    if (removed) this.leave(channel, topic)

    return removed
  }

  /**
   * Whether a local channel is on a topic
   * @param channel a connection on this shard
   * @param topic the topic
   */
  public isSubscribed(channel: Channel, topic: string): boolean {
    return this.channels.get(channel)?.has(topic) ?? false
  }

  /**
   * Local channels on a topic
   * @param topic the topic
   */
  public subscriberCount(topic: string): number {
    return this.topics.get(topic)?.size ?? 0
  }

  /**
   * Topics with local subscribers
   */
  public get topicCount(): number {
    return this.topics.size
  }

  /**
   * Counts since the gateway was made
   */
  public get stats(): GatewayStats {
    return {
      topics: this.topics.size,
      channels: this.channels.size,
      published: this.published,
      delivered: this.delivered,
    }
  }

  /**
   * Copies the bytes to every local subscriber
   * @param topic the topic
   * @param bytes a whole frame, skipping the pipelines
   */
  public publish(topic: string, bytes: Uint8Array | ByteBuf): number {
    const shared = new Uint8Array(
      bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes,
    )

    this.published += 1
    if (this.link.isOpen) this.link.broadcast(Gateway.topic, [topic, shared])
    return this.deliver(topic, shared)
  }

  /**
   * Stops listening and frees the link
   */
  public close(): void {
    if (this.closed) return
    this.closed = true

    this.link.off(Gateway.topic)
    this.topics.clear()
    this.channels.clear()
  }

  /**
   * Starts tracking a channel
   * @param channel a connection on this shard
   */
  private watch(channel: Channel): Set<string> {
    const joined = new Set<string>()
    this.channels.set(channel, joined)

    void channel.closed.then((): void => {
      this.forget(channel)
    })
    return joined
  }

  /**
   * Takes a closed channel off everything
   * @param channel just closed
   */
  private forget(channel: Channel): void {
    const joined = this.channels.get(channel)
    if (joined === undefined) return

    this.channels.delete(channel)
    for (const topic of joined) this.leave(channel, topic)
  }

  /**
   * Takes a member off a topic
   * @param channel who's leaving
   * @param topic what it leaves
   */
  private leave(channel: Channel, topic: string): void {
    const members = this.topics.get(topic)
    if (members === undefined) return

    members.delete(channel)
    if (members.size === 0) this.topics.delete(topic)
  }

  /**
   * Writes to this shard's subscribers
   * @param topic the topic
   * @param bytes the frame
   */
  private deliver(topic: string, bytes: Uint8Array): number {
    const members = this.topics.get(topic)
    if (members === undefined) return 0

    if (this.touched.size === 0) queueMicrotask(this.flusher)

    for (const channel of members) {
      channel.writeEncodedSync(bytes)
      this.touched.add(channel)
    }

    this.delivered += members.size
    return members.size
  }
}
