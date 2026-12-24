import type { Logger } from '../../../logger/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import { NoHandlerError } from '../../link/error/absent/index.ts'
import type { ShardLink } from '../../link/index.ts'

/**
 * A shard joining or leaving a topic, as it crosses the link
 */
type Change = readonly [topic: string, joined: boolean]

/**
 * Tracks remote shard subscriptions and synchronises topic lists across the link
 * @class
 */
export class RemoteDirectory {
  /**
   * Milliseconds before another try at a shard that didn't answer
   */
  private static readonly retryDelay: number = 1000

  /**
   * Carries publishes and topic syncs to other shards
   */
  private readonly link: ShardLink

  /**
   * Link topic for whole topic lists
   */
  private readonly topicsTopic: string

  /**
   * Link topic for single topic changes
   */
  private readonly changeTopic: string

  /**
   * Link topic for topic swap requests
   */
  private readonly syncTopic: string

  /**
   * Maximum topics accepted per remote shard, or 0 for unlimited
   */
  private readonly maxRemoteTopicsPerShard: number

  /**
   * Hears about shards with too many topics
   */
  private readonly logger: Logger

  /**
   * Reads this shard's local topic list
   */
  private readonly localTopics: () => string[]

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
   * Shards with more topics than are kept
   */
  private readonly crowded: Set<number>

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
  private timer: RuntimeTimeout | null

  /**
   * Closed yet
   */
  private closed: boolean

  /**
   * @param link the shard's link
   * @param topicsTopic link topic for full topic lists
   * @param changeTopic link topic for topic deltas
   * @param syncTopic link topic for sync handshakes
   * @param maxRemoteTopicsPerShard cap per remote shard, 0 for unlimited
   * @param logger hears about shards with too many topics
   * @param localTopics returns local topics with subscribers
   * @param onRelay delivers incoming relayed frames
   */
  public constructor(
    link: ShardLink,
    topicsTopic: string,
    changeTopic: string,
    syncTopic: string,
    maxRemoteTopicsPerShard: number,
    logger: Logger,
    localTopics: () => string[],
    onRelay: (topic: string, bytes: Uint8Array) => void,
  ) {
    this.link = link
    this.topicsTopic = topicsTopic
    this.changeTopic = changeTopic
    this.syncTopic = syncTopic
    this.maxRemoteTopicsPerShard = maxRemoteTopicsPerShard
    this.logger = logger
    this.localTopics = localTopics
    this.remote = new Map<number, Set<string>>()
    this.remoteByTopic = new Map<string, Set<number>>()
    this.unsyncedShards = new Set<number>()
    this.crowded = new Set<number>()
    this.owed = new Set<number>()
    this.targets = []
    this.timer = null
    this.closed = false
    this.lost = (shard: number): void => {
      this.clearRemote(shard)
      if (shard !== this.link.id && this.link.members.has(shard)) {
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
      this.crowded.delete(shard)
      this.owed.delete(shard)
    }

    link.bytes.onRelay(onRelay)
    link
      .on(this.topicsTopic, (data: unknown, from: number): void => {
        const topics = RemoteDirectory.readTopics(
          data,
          this.maxRemoteTopicsPerShard,
        )
        if (topics !== null) this.setRemoteTopics(from, topics)
      })
      .on(this.changeTopic, (data: unknown, from: number): void => {
        const change = RemoteDirectory.readChange(data)
        if (change !== null) this.updateRemoteTopic(from, change[0], change[1])
      })
      .handle(this.syncTopic, (data: unknown, from: number): boolean => {
        if (this.closed) return false

        const topics = RemoteDirectory.readTopics(
          data,
          this.maxRemoteTopicsPerShard,
        )
        if (topics === null) return false

        this.setRemoteTopics(from, topics)
        if (!link.send(from, this.topicsTopic, this.localTopics())) {
          this.owe(from)
        }

        return true
      })
    link.events.on('lost', this.lost)
    link.events.on('join', this.joined)
    link.events.on('leave', this.left)

    for (const shard of link.members.ids) {
      if (shard !== link.id) {
        this.unsyncedShards.add(shard)
        this.sync(shard)
      }
    }
  }

  /**
   * Reused list of remote shards that should receive a topic publish
   * @param topic the topic
   */
  public targetsFor(topic: string): readonly number[] {
    const targets = this.targets
    targets.length = 0
    if (!this.link.isOpen) return targets

    const subscribers = this.remoteByTopic.get(topic)
    if (subscribers !== undefined) {
      for (const shard of subscribers) targets.push(shard)
    }

    if (this.unsyncedShards.size > 0) {
      for (const shard of this.unsyncedShards) targets.push(shard)
    }

    return targets
  }

  /**
   * Tells the other shards a topic gained or lost its subscribers here
   * @param topic the topic
   * @param joined whether it has subscribers now
   */
  public announce(topic: string, joined: boolean): void {
    if (this.closed || !this.link.isOpen || this.link.members.count < 2) return

    for (const shard of this.link.members.ids) {
      if (shard === this.link.id) continue
      if (this.link.send(shard, this.changeTopic, [topic, joined])) continue

      this.owe(shard)
    }
  }

  /**
   * Stops listening and clears remote subscription indexes
   */
  public close(): void {
    if (this.closed) return
    this.closed = true

    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    this.link.bytes.offRelay()
    this.link
      .off(this.topicsTopic)
      .off(this.changeTopic)
      .unhandle(this.syncTopic)
    this.link.events.off('lost', this.lost)
    this.link.events.off('join', this.joined)
    this.link.events.off('leave', this.left)
    this.remote.clear()
    this.remoteByTopic.clear()
    this.unsyncedShards.clear()
    this.crowded.clear()
    this.owed.clear()
  }

  /**
   * Swaps topic lists with another shard
   * @param shard who to ask
   */
  private sync(shard: number): void {
    this.link
      .request<boolean>(shard, this.syncTopic, this.localTopics())
      .catch((error: unknown): void => {
        if (!(error instanceof NoHandlerError)) this.owe(shard)
      })
  }

  /**
   * Marks a shard for another try at swapping topic lists
   * @param shard who didn't get the list
   */
  private owe(shard: number): void {
    if (this.closed || !this.link.isOpen || !this.link.members.has(shard))
      return

    this.owed.add(shard)
    if (this.timer !== null) return

    this.timer = setTimeout((): void => {
      this.timer = null
      this.retry()
    }, RemoteDirectory.retryDelay)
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
   * Replaces a remote shard's topic set and reverse index entries
   * @param shard the remote shard
   * @param topics validated topics it currently subscribes to, or overflow
   */
  private setRemoteTopics(
    shard: number,
    topics: Set<string> | 'overflow',
  ): void {
    if (shard === this.link.id || !this.link.members.has(shard)) return

    this.clearRemote(shard)
    if (topics === 'overflow' || this.isOver(topics.size)) {
      this.overflow(shard)
      return
    }

    this.unsyncedShards.delete(shard)
    this.crowded.delete(shard)
    this.remote.set(shard, topics)
    for (const topic of topics) {
      let shards = this.remoteByTopic.get(topic)
      if (shards === undefined) {
        shards = new Set<number>()
        this.remoteByTopic.set(topic, shards)
      }

      shards.add(shard)
    }
  }

  /**
   * Whether a shard would have more topics than are kept
   * @param count how many it has
   */
  private isOver(count: number): boolean {
    const limit = this.maxRemoteTopicsPerShard

    return limit > 0 && count > limit
  }

  /**
   * Gives up on a shard's topics and relays every publish to it
   * @param shard the remote shard
   */
  private overflow(shard: number): void {
    this.clearRemote(shard)
    this.unsyncedShards.add(shard)
    if (this.crowded.has(shard)) return

    this.crowded.add(shard)
    this.logger.warn({ shard }, 'Shard has too many topics')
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
      if (this.isOver(wanted.size + 1)) {
        this.overflow(shard)
        return
      }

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
   * Validates an incoming topic list, or null
   * @param data raw payload received from another shard
   * @param limit maximum unique topics kept, 0 for unlimited
   */
  private static readTopics(
    data: unknown,
    limit: number,
  ): Set<string> | 'overflow' | null {
    if (!Array.isArray(data)) return null

    const topics = new Set<string>()
    for (const item of data) {
      if (typeof item !== 'string' || item.length === 0) return null

      topics.add(item)
      if (limit > 0 && topics.size > limit) return 'overflow'
    }

    return topics
  }

  /**
   * Validates an incoming topic change tuple, or null
   * @param data raw payload received from another shard
   */
  private static readChange(data: unknown): Change | null {
    if (!Array.isArray(data) || data.length !== 2) return null

    const topic: unknown = data[0]
    const joined: unknown = data[1]
    if (
      typeof topic !== 'string' ||
      topic.length === 0 ||
      typeof joined !== 'boolean'
    ) {
      return null
    }

    return [topic, joined]
  }
}
