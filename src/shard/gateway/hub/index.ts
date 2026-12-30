import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import { ConsoleLogger, type Logger } from '../../../logger/index.ts'
import { ByteBuf } from '../../../buffer/index.ts'
import type { Channel } from '../../../channel/index.ts'
import {
  SlowConsumerGuard,
  type SlowConsumerOptions,
} from '../../../channel/group/slow/index.ts'
import { News } from '../../../news/index.ts'
import type { ShardLink } from '../../link/index.ts'
import { LocalSubscriptions } from '../local/index.ts'
import { RemoteDirectory } from '../remote/index.ts'

/**
 * Settings for a shard gateway
 */
export type GatewayOptions = {
  /**
   * Backpressure policy for unwritable local channels
   */
  readonly slowConsumer?: SlowConsumerOptions

  /**
   * Maximum distinct local topics allowed, 0 for unlimited
   */
  readonly maxTopics?: number

  /**
   * Maximum topics one local channel may join, 0 for unlimited
   */
  readonly maxTopicsPerChannel?: number

  /**
   * Topics tracked per remote shard before it gets every publish, 65536 by default and 0 for unlimited
   */
  readonly maxRemoteTopicsPerShard?: number

  /**
   * Hears about shards with too many topics, the console by default
   */
  readonly logger?: Logger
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
   * Default limit on topics accepted from a single remote shard
   */
  public static readonly defaultMaxRemoteTopicsPerShard: number = 65536

  /**
   * Carries publishes to the other shards
   */
  private readonly link: ShardLink

  /**
   * Local topic and channel subscriptions
   */
  private readonly local: LocalSubscriptions

  /**
   * Remote shard subscriptions and topic synchronisation
   */
  private readonly remote: RemoteDirectory

  /**
   * Policy guard for unwritable local channels, or null
   */
  private readonly slow: SlowConsumerGuard | null

  /**
   * Bound eviction callback for slow closes
   */
  private readonly evict: (channel: Channel) => void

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
    if (link.bytes.relays) throw new Error('Link already has a gateway')

    const reason = Gateway.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const slow = SlowConsumerGuard.from(options.slowConsumer)

    this.link = link
    this.slow = slow
    this.closed = false
    this.published = 0
    this.delivered = 0
    this.local = new LocalSubscriptions(
      options.maxTopics ?? 0,
      options.maxTopicsPerChannel ?? 0,
      (topic: string, joined: boolean): void => {
        this.remote.announce(topic, joined)
      },
      (channel: Channel): void => {
        this.slow?.forget(channel)
      },
    )
    this.evict = (channel: Channel): void => {
      this.local.forget(channel)
    }
    this.remote = new RemoteDirectory(
      link,
      Gateway.topicsTopic,
      Gateway.changeTopic,
      Gateway.syncTopic,
      options.maxRemoteTopicsPerShard ?? Gateway.defaultMaxRemoteTopicsPerShard,
      options.logger ?? new ConsoleLogger(),
      (): string[] => this.local.topicNames(),
      (topic: string, bytes: Uint8Array): void => {
        this.deliver(topic, bytes)
      },
    )

    News.shared.gateway(this)
  }

  /**
   * Adds a local channel to a topic
   * @param channel a connection on this shard
   * @param topic any name, like a zone id
   */
  public subscribe(channel: Channel, topic: string): void {
    if (this.closed || topic.length === 0 || channel.isClosed) {
      return
    }

    this.local.subscribe(channel, topic)
  }

  /**
   * Takes a channel off a topic, false if it wasn't on it
   * @param channel a connection on this shard
   * @param topic the topic
   */
  public unsubscribe(channel: Channel, topic: string): boolean {
    return this.local.unsubscribe(channel, topic)
  }

  /**
   * Whether a local channel is on a topic
   * @param channel a connection on this shard
   * @param topic the topic
   */
  public isSubscribed(channel: Channel, topic: string): boolean {
    return this.local.isSubscribed(channel, topic)
  }

  /**
   * Local channels on a topic
   * @param topic the topic
   */
  public subscriberCount(topic: string): number {
    return this.local.subscriberCount(topic)
  }

  /**
   * False after close
   */
  public get isOpen(): boolean {
    return !this.closed
  }

  /**
   * Topics with local subscribers
   */
  public get topicCount(): number {
    return this.local.topicCount
  }

  /**
   * Counts since the gateway was made
   */
  public get stats(): GatewayStats {
    return {
      topics: this.local.topicCount,
      channels: this.local.channelCount,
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

    const members = this.local.snapshotOf(topic)
    const targets = this.remote.targetsFor(topic)
    if (members === null && targets.length === 0) return 0

    if (targets.length > 0) {
      if (members === null) {
        this.link.bytes.relay(targets, topic, Gateway.viewOf(bytes))
        return 0
      }

      const payload = Gateway.copyOf(bytes)
      this.link.bytes.relay(targets, topic, payload)
      return this.deliverTo(members, payload)
    }

    if (members === null) return 0

    const slow = this.slow
    if (slow === null) {
      const payload = Gateway.copyOf(bytes)
      for (const channel of members) channel.sendShared(payload)

      this.delivered += members.length
      return members.length
    }

    let payload: Uint8Array | null = null
    let count = 0
    for (const channel of members) {
      if (
        (!channel.isWritable || slow.isTracked(channel)) &&
        !slow.check(channel, this.evict)
      ) {
        continue
      }

      payload ??= Gateway.copyOf(bytes)
      channel.sendShared(payload)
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

    this.remote.close()
    this.local.clear()
    this.slow?.clear()
  }

  /**
   * Writes to this shard's subscribers
   * @param topic the topic
   * @param bytes the frame
   */
  private deliver(topic: string, bytes: Uint8Array): number {
    const members = this.local.snapshotOf(topic)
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
      for (const channel of members) channel.sendShared(bytes)

      this.delivered += members.length
      return members.length
    }

    let count = 0
    for (const channel of members) {
      if (
        (!channel.isWritable || slow.isTracked(channel)) &&
        !slow.check(channel, this.evict)
      ) {
        continue
      }

      channel.sendShared(bytes)
      count += 1
    }

    this.delivered += count
    return count
  }

  /**
   * Reason the gateway options are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: GatewayOptions): string | null {
    const maxTopics = options.maxTopics ?? 0
    if (!Number.isInteger(maxTopics) || maxTopics < 0) {
      return 'Max topics is invalid'
    }

    const maxTopicsPerChannel = options.maxTopicsPerChannel ?? 0
    if (!Number.isInteger(maxTopicsPerChannel) || maxTopicsPerChannel < 0) {
      return 'Max topics per channel is invalid'
    }

    const maxRemoteTopicsPerShard =
      options.maxRemoteTopicsPerShard ?? Gateway.defaultMaxRemoteTopicsPerShard
    if (
      !Number.isInteger(maxRemoteTopicsPerShard) ||
      maxRemoteTopicsPerShard < 0
    ) {
      return 'Max remote topics is invalid'
    }

    return null
  }

  /**
   * View of a frame's bytes for immediate synchronous relaying
   * @param bytes whole frame
   */
  private static viewOf(bytes: Uint8Array | ByteBuf): Uint8Array {
    return bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes
  }

  /**
   * Owned immutable copy of a frame's bytes for shared local delivery
   * @param bytes whole frame
   */
  private static copyOf(bytes: Uint8Array | ByteBuf): Uint8Array {
    return RuntimeBytesHelper.copyOf(Gateway.viewOf(bytes))
  }
}
