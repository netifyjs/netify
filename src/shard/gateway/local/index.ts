import type { Channel } from '../../../channel/index.ts'

/**
 * Tracks local channel subscriptions and cached per-topic snapshots
 * @class
 */
export class LocalSubscriptions {
  /**
   * This shard's subscribers, by topic
   */
  private readonly topics: Map<string, Set<Channel>>

  /**
   * Cached flat local subscriber snapshots, by topic
   */
  private readonly snapshots: Map<string, Channel[]>

  /**
   * Topics each open channel is on
   */
  private readonly channels: Map<Channel, Set<string>>

  /**
   * Channels that already have a close listener attached
   */
  private readonly watched: WeakSet<Channel>

  /**
   * Maximum distinct local topics allowed, or 0 for unlimited
   */
  private readonly maxTopics: number

  /**
   * Maximum topics one local channel may join, or 0 for unlimited
   */
  private readonly maxTopicsPerChannel: number

  /**
   * Notified on the first join or last leave of a topic
   */
  private readonly onTopicChange: (topic: string, joined: boolean) => void

  /**
   * Notified once a channel leaves every topic or closes
   */
  private readonly onChannelDrop: (channel: Channel) => void

  /**
   * @param maxTopics maximum distinct local topics, 0 for unlimited
   * @param maxTopicsPerChannel maximum topics per channel, 0 for unlimited
   * @param onTopicChange called on first join or last leave of a topic
   * @param onChannelDrop called once a channel has no topics left
   */
  public constructor(
    maxTopics: number,
    maxTopicsPerChannel: number,
    onTopicChange: (topic: string, joined: boolean) => void,
    onChannelDrop: (channel: Channel) => void,
  ) {
    this.topics = new Map<string, Set<Channel>>()
    this.snapshots = new Map<string, Channel[]>()
    this.channels = new Map<Channel, Set<string>>()
    this.watched = new WeakSet<Channel>()
    this.maxTopics = maxTopics
    this.maxTopicsPerChannel = maxTopicsPerChannel
    this.onTopicChange = onTopicChange
    this.onChannelDrop = onChannelDrop
  }

  /**
   * Adds a local channel to a topic
   * @param channel a connection on this shard
   * @param topic any name, like a zone id
   */
  public subscribe(channel: Channel, topic: string): void {
    const existing = this.channels.get(channel)
    if (existing?.has(topic) === true) return

    if (
      this.maxTopicsPerChannel > 0 &&
      (existing?.size ?? 0) >= this.maxTopicsPerChannel
    ) {
      return
    }

    const members = this.topics.get(topic)
    if (
      members === undefined &&
      this.maxTopics > 0 &&
      this.topics.size >= this.maxTopics
    ) {
      return
    }

    const joined = existing ?? this.watch(channel)
    joined.add(topic)

    if (members === undefined) {
      this.topics.set(topic, new Set<Channel>([channel]))
      this.snapshots.delete(topic)
      this.onTopicChange(topic, true)
      return
    }

    members.add(channel)
    this.snapshots.delete(topic)
  }

  /**
   * Takes a channel off a topic, false if it wasn't on it
   * @param channel a connection on this shard
   * @param topic the topic
   */
  public unsubscribe(channel: Channel, topic: string): boolean {
    const joined = this.channels.get(channel)
    if (!joined?.delete(topic)) return false

    this.leave(channel, topic)
    if (joined.size === 0) {
      this.channels.delete(channel)
      this.onChannelDrop(channel)
    }

    return true
  }

  /**
   * Takes a closed or evicted channel off every topic
   * @param channel the channel to drop
   */
  public forget(channel: Channel): void {
    this.onChannelDrop(channel)

    const joined = this.channels.get(channel)
    if (joined === undefined) return

    this.channels.delete(channel)
    for (const topic of joined) this.leave(channel, topic)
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
   * Subscribed local channels
   */
  public get channelCount(): number {
    return this.channels.size
  }

  /**
   * Current list of topics with local subscribers
   */
  public topicNames(): string[] {
    return [...this.topics.keys()]
  }

  /**
   * Flat local subscriber snapshot for a topic, or null
   * @param topic the topic
   */
  public snapshotOf(topic: string): readonly Channel[] | null {
    const cached = this.snapshots.get(topic)
    if (cached !== undefined) return cached

    const members = this.topics.get(topic)
    if (members === undefined) return null

    const snapshot = [...members]
    this.snapshots.set(topic, snapshot)
    return snapshot
  }

  /**
   * Drops all tracked topics and channels
   */
  public clear(): void {
    this.topics.clear()
    this.snapshots.clear()
    this.channels.clear()
  }

  /**
   * Starts tracking a channel
   * @param channel a connection on this shard
   */
  private watch(channel: Channel): Set<string> {
    const joined = new Set<string>()
    this.channels.set(channel, joined)
    if (!this.watched.has(channel)) {
      this.watched.add(channel)
      void channel.closed.then((): void => {
        this.forget(channel)
      })
    }

    return joined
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
    this.snapshots.delete(topic)
    if (members.size > 0) return

    this.topics.delete(topic)
    this.onTopicChange(topic, false)
  }
}
