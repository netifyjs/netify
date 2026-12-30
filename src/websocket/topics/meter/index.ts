import type { ByteJournal } from '../../../inspection/journal/index.ts'
import type { TopicSubscriber } from '../subscriber/index.ts'

/**
 * Counts what's published for tools
 * @class
 */
export class TopicMeter {
  /**
   * Bytes published to each topic
   */
  private readonly totals: Map<string, number>

  /**
   * Bytes in those totals a subscriber didn't get
   */
  private readonly missed: WeakMap<TopicSubscriber, number>

  /**
   * Where the messages of a subscriber are written down
   */
  private readonly journals: Map<TopicSubscriber, ByteJournal>

  /**
   * Starts at nothing
   */
  public constructor() {
    this.totals = new Map<string, number>()
    this.missed = new WeakMap<TopicSubscriber, number>()
    this.journals = new Map<TopicSubscriber, ByteJournal>()
  }

  /**
   * Counts a message
   * @param topic the topic
   * @param content what was published
   * @param members everyone on the topic
   * @param parked those who count it themselves
   * @param except the publisher's own subscriber, or null
   */
  public add(
    topic: string,
    content: Uint8Array | string,
    members: ReadonlySet<TopicSubscriber>,
    parked: ReadonlySet<TopicSubscriber> | undefined,
    except: TopicSubscriber | null,
  ): void {
    const bytes =
      typeof content === 'string'
        ? Buffer.byteLength(content, 'utf8')
        : content.length

    this.totals.set(topic, (this.totals.get(topic) ?? 0) + bytes)
    for (const subscriber of parked ?? []) this.miss(subscriber, bytes)
    if (except !== null && members.has(except) && !parked?.has(except)) {
      this.miss(except, bytes)
    }

    for (const [subscriber, journal] of this.journals) {
      if (subscriber === except || !members.has(subscriber)) continue

      journal.add('out', content)
    }
  }

  /**
   * Bytes a subscriber got since the last time
   * @param subscriber the subscriber
   * @param topics topics it's on
   * @param seen totals of the last time by topic
   */
  public take(
    subscriber: TopicSubscriber,
    topics: ReadonlySet<string>,
    seen: Map<string, number>,
  ): number {
    let sum = -(this.missed.get(subscriber) ?? 0)
    this.missed.delete(subscriber)
    for (const topic of seen.keys()) if (!topics.has(topic)) seen.delete(topic)

    for (const topic of topics) {
      const total = this.totals.get(topic) ?? 0
      sum += total - (seen.get(topic) ?? total)
      seen.set(topic, total)
    }

    return Math.max(0, sum)
  }

  /**
   * Writes down the messages of a subscriber
   * @param subscriber the subscriber
   * @param journal where they go
   */
  public tap(subscriber: TopicSubscriber, journal: ByteJournal): void {
    this.journals.set(subscriber, journal)
  }

  /**
   * Stops writing down the messages of a subscriber
   * @param subscriber the subscriber
   */
  public untap(subscriber: TopicSubscriber): void {
    this.journals.delete(subscriber)
  }

  /**
   * Lets go of a topic nobody is on
   * @param topic the topic
   */
  public forget(topic: string): void {
    this.totals.delete(topic)
  }

  /**
   * Notes bytes a subscriber didn't get
   * @param subscriber the subscriber
   * @param bytes how many
   */
  private miss(subscriber: TopicSubscriber, bytes: number): void {
    this.missed.set(subscriber, (this.missed.get(subscriber) ?? 0) + bytes)
  }
}
