import { ByteBuf } from '../../buffer/index.ts'
import type { Channel } from '../../channel/index.ts'
import {
  SlowConsumerGuard,
  type SlowConsumerOptions,
} from '../../channel/group/slow/index.ts'
import type { ShardLink } from '../link/index.ts'

/**
 * A shard joining or leaving a topic, as it crosses the link
 */
type Change = readonly [topic: string, joined: boolean]

/**
 * Settings for a shard gateway
 */
export type GatewayOptions = {
  /**
   * Backpressure policy for unwritable local channels
   */
  readonly slowConsumer?: SlowConsumerOptions
}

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

  /**
   * Frames dropped for unwritable local channels
   */
  readonly dropped: number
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
   * Cached flat local subscriber snapshots, by topic
   */
  private readonly topicSnapshots: Map<string, Channel[]>

  /**
   * Topics each open channel is on
   */
  private readonly channels: Map<Channel, Set<string>>

  /**
   * Topics each other shard has subscribers on
   */
  private readonly remote: Map<number, Set<string>>

  /**
   * Remote shards subscribed to each topic
   */
  private readonly remoteByTopic: Map<string, Set<number>>

  /**
   * Remote shards whose topic list hasn't arrived yet
   */
  private readonly unsyncedShards: Set<number>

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
   * Policy guard for unwritable local channels, or null
   */
  private readonly slow: SlowConsumerGuard | null

  /**
   * Bound eviction callback for slow closes
   */
  private readonly evict: (channel: Channel) => void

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
   * @param options gateway settings
   */
  public constructor(link: ShardLink, options: GatewayOptions = {}) {
    if (link.relays) throw new Error('Link already has a gateway')

    const slow = SlowConsumerGuard.from(options.slowConsumer)

    this.link = link
    this.topics = new Map<string, Set<Channel>>()
    this.topicSnapshots = new Map<string, Channel[]>()
    this.channels = new Map<Channel, Set<string>>()
    this.remote = new Map<number, Set<string>>()
    this.remoteByTopic = new Map<string, Set<number>>()
    this.unsyncedShards = new Set<number>()
    this.owed = new Set<number>()
    this.targets = []
    this.slow = slow
    this.evict = (channel: Channel): void => {
      this.forget(channel)
    }
    this.timer = null
    this.lost = (shard: number): void => {
      this.clearRemote(shard)
      if (shard !== this.link.id && this.link.has(shard)) {
        this.unsyncedShards.add(shard)
      }

      this.owe(shard)
    }
    this.joined = (shard: number): void => {
      if (shard !== this.link.id && !this.remote.has(shard)) {
        this.unsyncedShards.add(shard)
      }

      this.sync(shard)
    }
    this.left = (shard: number): void => {
      this.clearRemote(shard)
      this.unsyncedShards.delete(shard)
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
        this.setRemoteTopics(from, data as string[])
      })
      .on(Gateway.changeTopic, (data: unknown, from: number): void => {
        const [topic, joined] = data as Change
        this.updateRemoteTopic(from, topic, joined)
      })
      .handle(Gateway.syncTopic, (data: unknown, from: number): boolean => {
        if (this.closed) return false

        this.setRemoteTopics(from, data as string[])
        link.send(from, Gateway.topicsTopic, [...this.topics.keys()])
        return true
      })
      .watch(this.lost)
      .onJoin(this.joined)
      .onLeave(this.left)

    for (const shard of link.members) {
      if (shard !== link.id) {
        this.unsyncedShards.add(shard)
        this.sync(shard)
      }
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
      this.topicSnapshots.delete(topic)
      this.announce(topic, true)
      return
    }

    members.add(channel)
    this.topicSnapshots.delete(topic)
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
    if (joined.size === 0) this.slow?.forget(channel)
    return true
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
      dropped: this.slow?.dropped ?? 0,
    }
  }

  /**
   * Sends the bytes to every subscriber on any shard
   * @param topic the topic
   * @param bytes a whole frame, skipping the pipelines
   */
  public publish(topic: string, bytes: Uint8Array | ByteBuf): number {
    this.published += 1

    const members = this.snapshotOf(topic)
    const targets = this.targets
    targets.length = 0
    if (this.link.isOpen) {
      const subscribers = this.remoteByTopic.get(topic)
      if (subscribers !== undefined) {
        for (const shard of subscribers) targets.push(shard)
      }

      if (this.unsyncedShards.size > 0) {
        for (const shard of this.unsyncedShards) targets.push(shard)
      }
    }

    if (members === null && targets.length === 0) return 0

    if (targets.length > 0) {
      const payload = Gateway.bytesOf(bytes)
      this.link.relay(targets, topic, payload)
      if (members === null) return 0

      return this.deliverTo(members, payload)
    }

    if (members === null) return 0

    const slow = this.slow
    if (slow === null) {
      const payload = Gateway.bytesOf(bytes)
      for (const channel of members) channel.send(payload)

      this.delivered += members.length
      return members.length
    }

    let payload: Uint8Array | null = null
    let count = 0
    for (const channel of members) {
      if (
        (!channel.isWritable || slow.hasTracked) &&
        !slow.check(channel, this.evict)
      ) {
        continue
      }

      payload ??= Gateway.bytesOf(bytes)
      channel.send(payload)
      count += 1
    }

    this.delivered += count
    return count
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
    this.topicSnapshots.clear()
    this.channels.clear()
    this.remote.clear()
    this.remoteByTopic.clear()
    this.unsyncedShards.clear()
    this.owed.clear()
    this.slow?.clear()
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
    this.slow?.forget(channel)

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
    this.topicSnapshots.delete(topic)
    if (members.size > 0) return

    this.topics.delete(topic)
    this.announce(topic, false)
  }

  /**
   * Flat local subscriber snapshot for a topic, or null
   * @param topic the topic
   */
  private snapshotOf(topic: string): readonly Channel[] | null {
    const cached = this.topicSnapshots.get(topic)
    if (cached !== undefined) return cached

    const members = this.topics.get(topic)
    if (members === undefined) return null

    const snapshot = [...members]
    this.topicSnapshots.set(topic, snapshot)
    return snapshot
  }

  /**
   * Replaces a remote shard's topic set and reverse index entries
   * @param shard the remote shard
   * @param topics topics it currently subscribes to
   */
  private setRemoteTopics(shard: number, topics: readonly string[]): void {
    if (shard === this.link.id || !this.link.has(shard)) return

    this.clearRemote(shard)
    this.unsyncedShards.delete(shard)

    const next = new Set<string>(topics)
    this.remote.set(shard, next)
    for (const topic of next) {
      let shards = this.remoteByTopic.get(topic)
      if (shards === undefined) {
        shards = new Set<number>()
        this.remoteByTopic.set(topic, shards)
      }

      shards.add(shard)
    }
  }

  /**
   * Removes a remote shard from its forward and reverse topic indexes
   * @param shard the remote shard
   */
  private clearRemote(shard: number): void {
    const existing = this.remote.get(shard)
    if (existing === undefined) return

    for (const topic of existing) {
      const shards = this.remoteByTopic.get(topic)
      if (shards !== undefined) {
        shards.delete(shard)
        if (shards.size === 0) this.remoteByTopic.delete(topic)
      }
    }

    this.remote.delete(shard)
  }

  /**
   * Applies a single remote topic join or leave to both indexes
   * @param shard the remote shard
   * @param topic the topic
   * @param joined whether the shard gained subscribers
   */
  private updateRemoteTopic(
    shard: number,
    topic: string,
    joined: boolean,
  ): void {
    const wanted = this.remote.get(shard)
    if (wanted === undefined) return

    if (joined) {
      if (wanted.has(topic)) return

      wanted.add(topic)
      let shards = this.remoteByTopic.get(topic)
      if (shards === undefined) {
        shards = new Set<number>()
        this.remoteByTopic.set(topic, shards)
      }

      shards.add(shard)
      return
    }

    if (!wanted.delete(topic)) return

    const shards = this.remoteByTopic.get(topic)
    if (shards !== undefined) {
      shards.delete(shard)
      if (shards.size === 0) this.remoteByTopic.delete(topic)
    }
  }

  /**
   * Writes to this shard's subscribers
   * @param topic the topic
   * @param bytes the frame
   */
  private deliver(topic: string, bytes: Uint8Array): number {
    const members = this.snapshotOf(topic)
    if (members === null) return 0

    return this.deliverTo(members, bytes)
  }

  /**
   * Sends a ready payload to local subscribers
   * @param members snapshot of local channels
   * @param bytes frame payload
   */
  private deliverTo(members: readonly Channel[], bytes: Uint8Array): number {
    const slow = this.slow
    if (slow === null) {
      for (const channel of members) channel.send(bytes)

      this.delivered += members.length
      return members.length
    }

    let count = 0
    for (const channel of members) {
      if (
        (!channel.isWritable || slow.hasTracked) &&
        !slow.check(channel, this.evict)
      ) {
        continue
      }

      channel.send(bytes)
      count += 1
    }

    this.delivered += count
    return count
  }

  /**
   * Extracts raw bytes from a frame, copying pooled backing memory
   * @param bytes whole frame
   */
  private static bytesOf(bytes: Uint8Array | ByteBuf): Uint8Array {
    if (!(bytes instanceof ByteBuf)) return bytes

    const view = bytes.toUint8Array()
    return bytes.sharesBacking ? view.slice() : view
  }
}
