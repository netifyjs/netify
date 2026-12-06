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
   */
  post(message: Uint8Array | string): void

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
   * Bytes Bun queues per socket before it drops messages
   */
  public readonly limit: number

  /**
   * Every subscriber of each topic
   */
  private readonly members: Map<string, Set<TopicSubscriber>>

  /**
   * Parked subscribers of each topic
   */
  private readonly parked: Map<string, Set<TopicSubscriber>>

  /**
   * Runs before each publish so earlier flushed writes go first
   */
  private readonly settle: () => void

  /**
   * @param limit bytes Bun queues per socket before it drops messages
   * @param settle sends writes already flushed
   */
  public constructor(limit: number, settle: () => void) {
    this.limit = limit
    this.settle = settle
    this.members = new Map<string, Set<TopicSubscriber>>()
    this.parked = new Map<string, Set<TopicSubscriber>>()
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
   * Publishes once through Bun and queues it on every parked subscriber
   * @param publisher the server or the publishing socket
   * @param topic the topic
   * @param content what to send
   * @param except the publisher's own subscriber, or null
   */
  public publish(
    publisher: TopicPublisher,
    topic: string,
    content: Uint8Array | string,
    except: TopicSubscriber | null,
  ): number {
    this.settle()

    const parked = this.parked.get(topic)
    if (parked !== undefined) {
      const message = typeof content === 'string' ? content : content.slice()
      for (const subscriber of [...parked]) {
        if (subscriber !== except) subscriber.post(message)
      }
    }

    const result = publisher.publish(topic, content)
    if (result <= 0) this.check(topic, except)

    return result
  }

  /**
   * Parks subscribers Bun is now holding past its limit
   * @param topic the topic
   * @param except the publisher's own subscriber, or null
   */
  private check(topic: string, except: TopicSubscriber | null): void {
    const members = this.members.get(topic)
    if (members === undefined) return

    for (const subscriber of members) {
      if (subscriber === except || subscriber.isParked) continue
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
