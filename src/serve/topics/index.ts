/**
 * One socket's side of topic delivery
 */
export type TopicSubscriber = {
  /**
   * Whether Bun is off its topics and they queue here
   */
  readonly isParked: boolean

  /**
   * Bytes Bun still holds for it
   */
  readonly bufferedAmount: number

  /**
   * Queues a published message behind whatever is waiting
   * @param message what was published
   * @param bytes exact byte length of the message
   */
  post(message: Uint8Array | string, bytes?: number): void

  /**
   * Moves its topics off Bun for now
   */
  park(): void
}

/**
 * Whatever publishes natively, a server or a socket
 */
export type TopicPublisher = {
  /**
   * Bun's own publish
   * @param topic the topic
   * @param message what to send
   */
  publish(topic: string, message: Uint8Array | string): number
}

/**
 * Keeps published messages in order for sockets Bun is holding back
 * @class
 */
export class WebSocketTopics {
  /**
   * Bytes Bun may hold for a socket before its topics are parked
   */
  public readonly limit: number

  /**
   * Bytes Bun queues per socket before it drops messages
   */
  public readonly ceiling: number

  /**
   * Every subscriber of each topic
   */
  private readonly members: Map<string, Set<TopicSubscriber>>

  /**
   * Parked subscribers of each topic
   */
  private readonly parked: Map<string, Set<TopicSubscriber>>

  /**
   * Runs before each publish for a topic
   */
  private readonly settle: (topic: string) => void

  /**
   * Topics Bun pushed back on since the last check
   */
  private readonly due: Set<string>

  /**
   * Every live and retired server sharing these topics
   */
  private readonly servers: Set<TopicPublisher>

  /**
   * Checks the due topics from a microtask
   */
  private readonly sweeper: () => void

  /**
   * Most bytes Bun may have taken since the last check
   */
  private unchecked: number

  /**
   * Whether a check is queued
   */
  private queued: boolean

  /**
   * @param limit bytes Bun may hold for a socket before its topics are parked
   * @param settle sends writes already flushed for a topic
   * @param ceiling bytes Bun queues per socket before it drops messages
   */
  public constructor(
    limit: number,
    settle: (topic: string) => void,
    ceiling = limit,
  ) {
    this.limit = limit
    this.ceiling = ceiling
    this.settle = settle
    this.members = new Map<string, Set<TopicSubscriber>>()
    this.parked = new Map<string, Set<TopicSubscriber>>()
    this.due = new Set<string>()
    this.servers = new Set<TopicPublisher>()
    this.sweeper = (): void => {
      this.queued = false
      this.sweep()
    }
    this.unchecked = 0
    this.queued = false
  }

  /**
   * Notes a subscriber joining a topic
   * @param topic the topic
   * @param subscriber who joined
   */
  public join(topic: string, subscriber: TopicSubscriber): void {
    WebSocketTopics.add(this.members, topic, subscriber)
  }

  /**
   * Notes a subscriber leaving a topic
   * @param topic the topic
   * @param subscriber who left
   */
  public leave(topic: string, subscriber: TopicSubscriber): void {
    WebSocketTopics.remove(this.members, topic, subscriber)
    WebSocketTopics.remove(this.parked, topic, subscriber)
  }

  /**
   * Takes over a topic for a backed up subscriber
   * @param topic the topic
   * @param subscriber who backed up
   */
  public park(topic: string, subscriber: TopicSubscriber): void {
    WebSocketTopics.add(this.parked, topic, subscriber)
  }

  /**
   * Hands a topic back to Bun for a subscriber
   * @param topic the topic
   * @param subscriber who caught up
   */
  public unpark(topic: string, subscriber: TopicSubscriber): void {
    WebSocketTopics.remove(this.parked, topic, subscriber)
  }

  /**
   * Parked subscribers on a topic
   * @param topic the topic
   */
  public count(topic: string): number {
    return this.parked.get(topic)?.size ?? 0
  }

  /**
   * Registers a server generation for cross-generation publishes
   * @param server live or retired server
   */
  public addServer(server: TopicPublisher): void {
    this.servers.add(server)
  }

  /**
   * Removes a drained server generation from cross-generation publishes
   * @param server server that finished draining
   */
  public removeServer(server: TopicPublisher): void {
    this.servers.delete(server)
  }

  /**
   * Aggregates signed publish results across server generations without cancelling backpressure
   * @param first result so far
   * @param second result from another generation
   */
  public static combine(first: number, second: number): number {
    if (first < 0 || second < 0) return Math.min(first, second)

    return first + second
  }

  /**
   * Publishes once through Bun and queues it on every parked subscriber
   * @param publisher the server or the publishing socket
   * @param topic the topic
   * @param content what to send
   * @param except the publisher's own subscriber, or null
   * @param owner server generation owning the publishing socket, or null
   */
  public publish(
    publisher: TopicPublisher,
    topic: string,
    content: Uint8Array | string,
    except: TopicSubscriber | null,
    owner: TopicPublisher | null = null,
  ): number {
    this.settle(topic)

    let parked: Set<TopicSubscriber> | undefined
    if (this.parked.size > 0) {
      parked = this.parked.get(topic)
      if (
        parked !== undefined &&
        parked.size > 0 &&
        !(parked.size === 1 && except !== null && parked.has(except))
      ) {
        const message = typeof content === 'string' ? content : content.slice()
        const bytes =
          typeof message === 'string'
            ? Buffer.byteLength(message, 'utf8')
            : message.length
        for (const subscriber of parked) {
          if (subscriber !== except) subscriber.post(message, bytes)
        }
      }
    }

    let result = publisher.publish(topic, content)
    if (
      result < 0 ||
      (result === 0 && this.shouldDefer(topic, content, except, parked))
    ) {
      this.defer(topic, content)
    }

    if (owner !== null && this.servers.size > 1) {
      for (const server of this.servers) {
        if (server === owner) continue

        result = WebSocketTopics.combine(
          result,
          this.publishExtra(server, topic, content),
        )
      }
    }

    return result
  }

  /**
   * Publishes through a retired server and tracks its backpressure
   * @param publisher earlier server still draining sockets
   * @param topic the topic
   * @param content what to send
   */
  public publishExtra(
    publisher: TopicPublisher,
    topic: string,
    content: Uint8Array | string,
  ): number {
    const result = publisher.publish(topic, content)
    if (
      result < 0 ||
      (result === 0 &&
        this.shouldDefer(
          topic,
          content,
          null,
          this.parked.size > 0 ? this.parked.get(topic) : undefined,
        ))
    ) {
      this.defer(topic, content)
    }

    return result
  }

  /**
   * Whether a zero publish result still has an unparked subscriber to check
   * @param topic the topic
   * @param content what was published
   * @param except the publisher's own subscriber, or null
   * @param parked parked subscribers for the topic, or undefined
   */
  private shouldDefer(
    topic: string,
    content: Uint8Array | string,
    except: TopicSubscriber | null,
    parked: Set<TopicSubscriber> | undefined,
  ): boolean {
    if (content.length === 0) return false

    const members = this.members.get(topic)
    if (members === undefined || members.size === 0) return false

    const unparked = members.size - (parked?.size ?? 0)
    if (unparked <= 0) return false
    if (
      unparked === 1 &&
      except !== null &&
      members.has(except) &&
      !(parked?.has(except) ?? false)
    ) {
      return false
    }

    return true
  }

  /**
   * Queues a topic for a check, or checks straight away near the ceiling
   * @param topic the topic Bun pushed back on
   * @param content what was published
   */
  private defer(topic: string, content: Uint8Array | string): void {
    this.due.add(topic)
    this.unchecked +=
      typeof content === 'string' ? content.length * 3 : content.length
    if (this.unchecked >= this.ceiling - this.limit) {
      this.sweep()
      return
    }

    if (this.queued) return

    this.queued = true
    queueMicrotask(this.sweeper)
  }

  /**
   * Checks every due topic once
   */
  private sweep(): void {
    this.unchecked = 0
    for (const topic of this.due) this.check(topic)

    this.due.clear()
  }

  /**
   * Parks subscribers Bun is now holding past the limit
   * @param topic the topic
   */
  private check(topic: string): void {
    const members = this.members.get(topic)
    if (members === undefined) return

    for (const subscriber of members) {
      if (subscriber.isParked) continue
      if (subscriber.bufferedAmount > this.limit) subscriber.park()
    }
  }

  /**
   * Adds to a topic's set
   * @param map the sets by topic
   * @param topic the topic
   * @param subscriber who to add
   */
  private static add(
    map: Map<string, Set<TopicSubscriber>>,
    topic: string,
    subscriber: TopicSubscriber,
  ): void {
    const set = map.get(topic)
    if (set !== undefined) {
      set.add(subscriber)
      return
    }

    map.set(topic, new Set<TopicSubscriber>([subscriber]))
  }

  /**
   * Takes out of a topic's set
   * @param map the sets by topic
   * @param topic the topic
   * @param subscriber who to take out
   */
  private static remove(
    map: Map<string, Set<TopicSubscriber>>,
    topic: string,
    subscriber: TopicSubscriber,
  ): void {
    const set = map.get(topic)
    if (set === undefined) return

    set.delete(subscriber)
    if (set.size === 0) map.delete(topic)
  }
}
