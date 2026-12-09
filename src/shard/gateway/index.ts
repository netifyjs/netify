import { ByteBuf } from '../../buffer/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { ShardLink } from '../link/index.ts'

/**
 * A shard joining or leaving a topic, as it crosses the link
 */
type Change = readonly [topic: string, joined: boolean]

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
   * Link topic a shard's whole topic list is sent on
   */
  public static readonly topicsTopic: string = 'netify:topics'

  /**
   * Link topic a single join or leave is sent on
   */
  public static readonly changeTopic: string = 'netify:topic'

  /**
   * Link topic a shard asks to swap topic lists on
   */
  public static readonly syncTopic: string = 'netify:sync'

  /**
   * Milliseconds before another try at a shard that didn't answer
   */
  private static readonly retryDelay: number = 1000

  /**
   * What a link says for a shard with no gateway
   */
  private static readonly absent: string = 'Topic has no handler'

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
   * Topics each other shard has subscribers on
   */
  private readonly remote: Map<number, Set<string>>

  /**
   * Shards still owed this shard's topic list
   */
  private readonly owed: Set<number>

  /**
   * Shards one publish goes to, reused
   */
  private readonly targets: number[]

  /**
   * Bound for the link's watcher list
   */
  private readonly lost: (shard: number) => void

  /**
   * Swaps topic lists with a shard that joined
   */
  private readonly joined: (shard: number) => void

  /**
   * Forgets a shard that left
   */
  private readonly left: (shard: number) => void

  /**
   * Tries the owed shards again, or null
   */
  private timer: Timer | null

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
    if (link.relays) throw new Error('Link already has a gateway')

    this.link = link
    this.topics = new Map<string, Set<Channel>>()
    this.channels = new Map<Channel, Set<string>>()
    this.remote = new Map<number, Set<string>>()
    this.owed = new Set<number>()
    this.targets = []
    this.timer = null
    this.lost = (shard: number): void => {
      this.remote.delete(shard)
      this.owe(shard)
    }
    this.joined = (shard: number): void => {
      this.sync(shard)
    }
    this.left = (shard: number): void => {
      this.remote.delete(shard)
      this.owed.delete(shard)
    }

    this.closed = false
    this.published = 0
    this.delivered = 0
    link
      .onRelay((topic: string, bytes: Uint8Array): void => {
        this.deliver(topic, bytes)
      })
      .on(Gateway.topicsTopic, (data: unknown, from: number): void => {
        this.remote.set(from, new Set<string>(data as string[]))
      })
      .on(Gateway.changeTopic, (data: unknown, from: number): void => {
        const [topic, joined] = data as Change
        const wanted = this.remote.get(from)
        if (joined) wanted?.add(topic)
        else wanted?.delete(topic)
      })
      .handle(Gateway.syncTopic, (data: unknown, from: number): boolean => {
        if (this.closed) return false

        this.remote.set(from, new Set<string>(data as string[]))
        link.send(from, Gateway.topicsTopic, [...this.topics.keys()])
        return true
      })
      .watch(this.lost)
      .onJoin(this.joined)
      .onLeave(this.left)

    for (const shard of link.members) {
      if (shard !== link.id) this.sync(shard)
    }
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
      this.announce(topic, true)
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
   * Sends the bytes to every subscriber on any shard
   * @param topic the topic
   * @param bytes a whole frame, skipping the pipelines
   */
  public publish(topic: string, bytes: Uint8Array | ByteBuf): number {
    this.published += 1

    const members = this.topics.get(topic)
    const targets = this.targets
    targets.length = 0
    if (this.link.isOpen) {
      for (const shard of this.link.members) {
        if (shard === this.link.id) continue

        const wanted = this.remote.get(shard)
        if (wanted === undefined || wanted.has(topic)) targets.push(shard)
      }
    }

    if (members === undefined && targets.length === 0) return 0

    const payload =
      bytes instanceof ByteBuf
        ? bytes.sharesBacking
          ? bytes.toUint8Array().slice()
          : bytes.toUint8Array()
        : bytes

    if (targets.length > 0) this.link.relay(targets, topic, payload)
    if (members === undefined) return 0

    for (const channel of members) channel.send(payload)

    this.delivered += members.size
    return members.size
  }

  /**
   * Stops listening and frees the link
   */
  public close(): void {
    if (this.closed) return
    this.closed = true

    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    this.link
      .offRelay()
      .off(Gateway.topicsTopic)
      .off(Gateway.changeTopic)
      .unhandle(Gateway.syncTopic)
      .unwatch(this.lost)
      .offJoin(this.joined)
      .offLeave(this.left)
    this.topics.clear()
    this.channels.clear()
    this.remote.clear()
    this.owed.clear()
  }

  /**
   * Tells the other shards a topic gained or lost its subscribers here
   * @param topic the topic
   * @param joined whether it has subscribers now
   */
  private announce(topic: string, joined: boolean): void {
    if (this.closed || !this.link.isOpen || this.link.members.length < 2) return

    this.link.broadcast(Gateway.changeTopic, [topic, joined])
  }

  /**
   * Swaps topic lists with another shard
   * @param shard who to ask
   */
  private sync(shard: number): void {
    this.link
      .request<boolean>(shard, Gateway.syncTopic, [...this.topics.keys()])
      .catch((error: unknown): void => {
        const absent =
          error instanceof Error && error.message === Gateway.absent
        if (!absent) this.owe(shard)
      })
  }

  /**
   * Marks a shard for another try at swapping topic lists
   * @param shard who didn't get the list
   */
  private owe(shard: number): void {
    if (this.closed || !this.link.isOpen || !this.link.has(shard)) return

    this.owed.add(shard)
    if (this.timer !== null) return

    this.timer = setTimeout((): void => {
      this.timer = null
      this.retry()
    }, Gateway.retryDelay)
    this.timer.unref()
  }

  /**
   * Asks every owed shard again
   */
  private retry(): void {
    if (this.closed || !this.link.isOpen) return

    const owed = [...this.owed]
    this.owed.clear()
    for (const shard of owed) this.sync(shard)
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
    if (members.size > 0) return

    this.topics.delete(topic)
    this.announce(topic, false)
  }

  /**
   * Writes to this shard's subscribers
   * @param topic the topic
   * @param bytes the frame
   */
  private deliver(topic: string, bytes: Uint8Array): number {
    const members = this.topics.get(topic)
    if (members === undefined) return 0

    for (const channel of members) channel.send(bytes)

    this.delivered += members.size
    return members.size
  }
}
