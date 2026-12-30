import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import type { Flushable } from '../../../channel/flush/flushable/index.ts'
import { HeldTopics } from '../held/index.ts'
import { TopicMeter } from '../meter/index.ts'
import type { TopicPublisher } from '../publisher/index.ts'
import type { TopicSubscriber } from '../subscriber/index.ts'

/**
 * Keeps published messages in order for sockets Bun is holding back
 * @class
 */
export class WebSocketTopics implements Flushable {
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
   * Publishes waiting out the flush delay, or null
   */
  private readonly held: HeldTopics | null

  /**
   * Most bytes Bun may have taken since the last check
   */
  private unchecked: number

  /**
   * Whether a check is queued
   */
  private queued: boolean

  /**
   * Counts what's published, or null
   */
  private meter: TopicMeter | null

  /**
   * How many tools want it counted
   */
  private readers: number

  /**
   * @param limit bytes Bun may hold for a socket before its topics are parked
   * @param settle sends writes already flushed for a topic
   * @param ceiling bytes Bun queues per socket before it drops messages
   * @param delay milliseconds a publish waits for others
   */
  public constructor(
    limit: number,
    settle: (topic: string) => void,
    ceiling = limit,
    delay = 0,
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
    this.held = delay > 0 ? new HeldTopics(delay, ceiling - limit) : null
    this.unchecked = 0
    this.queued = false
    this.meter = null
    this.readers = 0
  }

  /**
   * Starts counting what's published
   */
  public measure(): TopicMeter {
    this.readers += 1
    this.meter ??= new TopicMeter()
    return this.meter
  }

  /**
   * Stops counting after the last reader
   */
  public rest(): void {
    this.readers -= 1
    if (this.readers === 0) this.meter = null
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
    if (this.meter !== null && !this.members.has(topic)) {
      this.meter.forget(topic)
    }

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
   * Everyone on a topic while publishes are held, or null
   * @param topic the topic
   */
  public expected(topic: string): number | null {
    if (this.held === null || this.held.isEmpty) return null

    return this.members.get(topic)?.size ?? 0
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
    const { held } = this
    if (held !== null) {
      const weight = WebSocketTopics.weightOf(content)
      if (!held.fits(weight)) this.send()
      if (held.fits(weight)) {
        return this.hold(held, publisher, topic, content, except, owner)
      }

      this.sweep()
    }

    this.settle(topic)
    if (this.meter !== null) this.weigh(topic, content, except)
    if (this.parked.size > 0) this.post(topic, content, except)

    return this.deliver(publisher, topic, content, except, owner)
  }

  /**
   * Changes a socket's native topics behind the publishes still held
   * @param change subscribes or unsubscribes it
   */
  public apply(change: () => void): void {
    if (this.held === null || this.held.isEmpty) change()
    else this.held.add(change, 0)
  }

  /**
   * Lets go of every held publish
   */
  public send(): void {
    if (this.held === null || this.held.isEmpty) return

    this.held.run()
    this.sweep()
  }

  /**
   * Holds a publish for the flush delay
   * @param held where it waits
   * @param publisher the server or the publishing socket
   * @param topic the topic
   * @param content what to send
   * @param except the publisher's own subscriber, or null
   * @param owner server generation owning the publishing socket, or null
   */
  private hold(
    held: HeldTopics,
    publisher: TopicPublisher,
    topic: string,
    content: Uint8Array | string,
    except: TopicSubscriber | null,
    owner: TopicPublisher | null,
  ): number {
    const members = this.members.get(topic)
    if (members === undefined) return 0
    if (members.size === 1 && except !== null && members.has(except)) return 0

    if (held.isEmpty) {
      this.sweep()
      held.book(this)
    }

    const message =
      typeof content === 'string' ? content : RuntimeBytesHelper.copyOf(content)
    if (this.meter !== null) this.weigh(topic, message, except)
    if (this.parked.size > 0) this.post(topic, message, except)

    held.add((): void => {
      this.deliver(publisher, topic, message, except, owner)
    }, WebSocketTopics.weightOf(message))
    return typeof message === 'string'
      ? Buffer.byteLength(message, 'utf8')
      : message.length
  }

  /**
   * Queues a message on every parked subscriber
   * @param topic the topic
   * @param content what was published
   * @param except the publisher's own subscriber, or null
   */
  private post(
    topic: string,
    content: Uint8Array | string,
    except: TopicSubscriber | null,
  ): void {
    const parked = this.parked.get(topic)
    if (parked === undefined || parked.size === 0) return
    if (parked.size === 1 && except !== null && parked.has(except)) return

    const message =
      typeof content === 'string' ? content : RuntimeBytesHelper.copyOf(content)
    const bytes =
      typeof message === 'string'
        ? Buffer.byteLength(message, 'utf8')
        : message.length
    for (const subscriber of parked) {
      if (subscriber !== except) subscriber.post(message, bytes)
    }
  }

  /**
   * Publishes through every server generation
   * @param publisher the server or the publishing socket
   * @param topic the topic
   * @param content what to send
   * @param except the publisher's own subscriber, or null
   * @param owner server generation owning the publishing socket, or null
   */
  private deliver(
    publisher: TopicPublisher,
    topic: string,
    content: Uint8Array | string,
    except: TopicSubscriber | null,
    owner: TopicPublisher | null,
  ): number {
    let result = this.fanOut(publisher, topic, content, except)
    if (owner === null || this.servers.size < 2) return result

    for (const server of this.servers) {
      if (server === owner) continue

      result = WebSocketTopics.combine(
        result,
        this.fanOut(server, topic, content, null),
      )
    }

    return result
  }

  /**
   * Publishes natively and notes any backpressure
   * @param publisher a server or the publishing socket
   * @param topic the topic
   * @param content what to send
   * @param except the publisher's own subscriber, or null
   */
  private fanOut(
    publisher: TopicPublisher,
    topic: string,
    content: Uint8Array | string,
    except: TopicSubscriber | null,
  ): number {
    const result = publisher.publish(topic, content)
    if (
      result < 0 ||
      (result === 0 &&
        this.shouldDefer(
          topic,
          content,
          except,
          this.parked.size > 0 ? this.parked.get(topic) : undefined,
        ))
    ) {
      this.defer(topic, content)
    }

    return result
  }

  /**
   * Counts a message for tools
   * @param topic the topic
   * @param content what was published
   * @param except the publisher's own subscriber, or null
   */
  private weigh(
    topic: string,
    content: Uint8Array | string,
    except: TopicSubscriber | null,
  ): void {
    const members = this.members.get(topic)
    if (members === undefined) return

    this.meter?.add(topic, content, members, this.parked.get(topic), except)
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
    this.unchecked += WebSocketTopics.weightOf(content)
    if (this.held?.isRunning === true) return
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
   * Most bytes a message can take
   * @param content the message
   */
  private static weightOf(content: Uint8Array | string): number {
    return typeof content === 'string' ? content.length * 3 : content.length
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
