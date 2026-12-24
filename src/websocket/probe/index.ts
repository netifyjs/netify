import type { Channel } from '../../channel/connection/index.ts'
import { ChannelProbe } from '../../inspection/channel/index.ts'
import type { ByteTotals } from '../../inspection/connection/index.ts'
import type { ByteJournal } from '../../inspection/journal/index.ts'
import type { WebSocketOutbound } from '../outbound/index.ts'
import type { TopicMeter } from '../topics/meter/index.ts'
import type { WebSocketTopics } from '../topics/topics/index.ts'

/**
 * Settings for a WebSocket connection up close
 */
export type SocketProbeOptions = {
  /**
   * Topics of the server
   */
  readonly topics: WebSocketTopics

  /**
   * The connection's side of them
   */
  readonly subscriber: WebSocketOutbound

  /**
   * What to call it, or null
   */
  readonly namer: ((channel: Channel) => string | null) | null

  /**
   * Whether it connected since the last look
   */
  readonly isNew: boolean
}

/**
 * A WebSocket connection up close, with what it gets from topics
 * @class
 */
export class SocketProbe extends ChannelProbe {
  /**
   * Topics of a connection without any
   */
  private static readonly none: ReadonlySet<string> = new Set<string>()

  /**
   * Topics of the server
   */
  private readonly topics: WebSocketTopics

  /**
   * The connection's side of them
   */
  private readonly subscriber: WebSocketOutbound

  /**
   * Counts what's published, or null after the end
   */
  private meter: TopicMeter | null

  /**
   * Totals it read last by topic
   */
  private readonly seen: Map<string, number>

  /**
   * Bytes it got from topics
   */
  private published: number

  /**
   * @param channel the connection
   * @param options its topics and what to call it
   */
  public constructor(channel: Channel, options: SocketProbeOptions) {
    super(channel, 'websocket', options.namer, options.isNew)

    this.topics = options.topics
    this.subscriber = options.subscriber
    this.meter = options.topics.measure()
    this.seen = new Map<string, number>()
    this.published = 0
    this.count()
  }

  /**
   * Lets go of the connection
   */
  public override end(): void {
    super.end()
    if (this.meter === null) return

    this.meter = null
    this.topics.rest()
  }

  /**
   * Bytes so far
   */
  protected override totals(): ByteTotals {
    this.published += this.count()
    const { received, sent } = super.totals()

    return { received, sent: sent + this.published }
  }

  /**
   * Sends its bytes to a journal
   * @param journal where they're written down
   */
  protected override attach(journal: ByteJournal): void {
    super.attach(journal)
    this.meter?.tap(this.subscriber, journal)
  }

  /**
   * Takes the journal out again
   */
  protected override detach(): void {
    super.detach()
    this.meter?.untap(this.subscriber)
  }

  /**
   * Bytes it got from topics since the last time
   */
  private count(): number {
    const { meter, subscriber, seen } = this
    return (
      meter?.take(subscriber, subscriber.joined ?? SocketProbe.none, seen) ?? 0
    )
  }
}
