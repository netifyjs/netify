import type { TopicSubscriber, WebSocketTopics } from '../../topics/index.ts'
import type { WebSocketSink } from '../sink/index.ts'

/**
 * Topic subscriptions and parking state for an outbound socket
 * @class
 */
export class OutboundSubscriptions {
  /**
   * The native socket
   */
  private readonly socket: WebSocketSink

  /**
   * Topic bookkeeping shared across the server
   */
  private readonly topics: WebSocketTopics

  /**
   * Subscriber registered with the shared topics table
   */
  private readonly owner: TopicSubscriber

  /**
   * Topics joined by this channel, or null
   */
  private active: Set<string> | null

  /**
   * Whether topics are parked off Bun
   */
  private parked: boolean

  /**
   * @param socket the native socket
   * @param topics shared topic table
   * @param owner subscriber receiving parked publishes
   */
  public constructor(
    socket: WebSocketSink,
    topics: WebSocketTopics,
    owner: TopicSubscriber,
  ) {
    this.socket = socket
    this.topics = topics
    this.owner = owner
    this.active = null
    this.parked = false
  }

  /**
   * Whether its topics are off Bun
   */
  public get isParked(): boolean {
    return this.parked
  }

  /**
   * Whether at least one topic is joined
   */
  public get hasAny(): boolean {
    return this.active !== null && this.active.size > 0
  }

  /**
   * Topics currently joined, or null
   */
  public get joined(): ReadonlySet<string> | null {
    return this.active
  }

  /**
   * Whether a specific topic is joined
   * @param topic topic name
   */
  public has(topic: string): boolean {
    return this.active?.has(topic) ?? false
  }

  /**
   * Starts getting a topic
   * @param topic topic name
   */
  public subscribe(topic: string): boolean {
    this.active ??= new Set<string>()
    if (this.active.has(topic)) return false

    this.active.add(topic)
    this.topics.join(topic, this.owner)
    if (!this.parked) {
      this.join(topic)
      return true
    }

    this.topics.park(topic, this.owner)
    return true
  }

  /**
   * Stops getting a topic
   * @param topic topic name
   */
  public unsubscribe(topic: string): boolean {
    if (!(this.active?.delete(topic) ?? false)) return false

    this.topics.leave(topic, this.owner)
    if (!this.parked) this.quit(topic)
    return true
  }

  /**
   * Moves active topics off Bun
   */
  public park(): void {
    if (this.parked) return

    this.parked = true
    if (this.active === null) return

    for (const topic of this.active) {
      this.quit(topic)
      this.topics.park(topic, this.owner)
    }
  }

  /**
   * Hands parked topics back to Bun below the park limit
   * @param bufferedAmount bytes Bun currently holds
   */
  public unpark(bufferedAmount: number): void {
    if (!this.parked || bufferedAmount > this.topics.limit) return

    this.parked = false
    if (this.active === null) return

    const open = this.socket.readyState === 1
    for (const topic of this.active) {
      this.topics.unpark(topic, this.owner)
      if (open) this.join(topic)
    }
  }

  /**
   * Lets go of publishes held for the flush delay
   */
  public release(): void {
    this.topics.send()
  }

  /**
   * Leaves all topics and resets parking state
   */
  public clear(): void {
    if (this.active !== null) {
      for (const topic of this.active) this.topics.leave(topic, this.owner)
      this.active.clear()
    }

    this.parked = false
  }

  /**
   * Has Bun send it a topic
   * @param topic topic name
   */
  private join(topic: string): void {
    this.topics.apply((): void => {
      this.socket.subscribe(topic)
    })
  }

  /**
   * Has Bun stop sending it a topic
   * @param topic topic name
   */
  private quit(topic: string): void {
    this.topics.apply((): void => {
      this.socket.unsubscribe(topic)
    })
  }
}
