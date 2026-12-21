import type { Channel } from '../../../channel/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import { PrometheusFormatter, type PrometheusOptions } from '../format/index.ts'
import { LatencyTracker } from '../latency/index.ts'
import type { MetricsReading } from '../reading/index.ts'

/**
 * Settings for MetricsHandler
 */
export type MetricsOptions = {
  /**
   * Times the handlers after this one, off by default
   */
  readonly timing?: boolean
}

/**
 * Counters for every channel the handler has seen
 */
export type MetricsSnapshot = {
  /**
   * Channels open now
   */
  readonly connections: number

  /**
   * Channels opened since the start
   */
  readonly opened: number

  /**
   * Channels closed since the start
   */
  readonly closed: number

  /**
   * Bytes read from sockets since the start
   */
  readonly bytesRead: number

  /**
   * Bytes sockets have taken since the start
   */
  readonly bytesWritten: number

  /**
   * Messages that reached the handler since the start
   */
  readonly messagesRead: number

  /**
   * Bytes queued for open sockets now
   */
  readonly pendingBytes: number

  /**
   * Milliseconds since the last snapshot
   */
  readonly elapsed: number

  /**
   * Bytes read per second since the last snapshot
   */
  readonly readRate: number

  /**
   * Bytes written per second since the last snapshot
   */
  readonly writeRate: number

  /**
   * Messages per second since the last snapshot
   */
  readonly messageRate: number

  /**
   * Average microseconds per message in later handlers since the last snapshot, 0 without timing
   */
  readonly averageTime: number

  /**
   * Slowest message in microseconds since the last snapshot, 0 without timing
   */
  readonly slowestTime: number

  /**
   * Median message latency in milliseconds since the last snapshot, 0 without timing
   */
  readonly latencyP50Ms: number

  /**
   * 95th percentile message latency in milliseconds since the last snapshot, 0 without timing
   */
  readonly latencyP95Ms: number

  /**
   * 99th percentile message latency in milliseconds since the last snapshot, 0 without timing
   */
  readonly latencyP99Ms: number
}

/**
 * Totals kept between snapshots
 */
export type MetricsTotals = {
  /**
   * Time the snapshot was taken
   */
  at: number

  /**
   * Bytes read
   */
  bytesRead: number

  /**
   * Bytes written
   */
  bytesWritten: number

  /**
   * Messages read
   */
  messagesRead: number
}

/**
 * Counts connections, bytes and messages for every channel it's added to
 * @class
 */
export class MetricsHandler extends InboundHandlerAdapter<unknown> {
  /**
   * Latency ring for timed pipelines, or null
   */
  private readonly latency: LatencyTracker | null

  /**
   * Channels open now
   */
  private readonly live: Set<Channel>

  /**
   * Totals at the last snapshot
   */
  private readonly last: MetricsTotals

  /**
   * Channels opened
   */
  private opened: number

  /**
   * Channels closed
   */
  private closed: number

  /**
   * Bytes read by channels no longer watched
   */
  private leftRead: number

  /**
   * Bytes written by channels no longer watched
   */
  private leftWritten: number

  /**
   * Messages read
   */
  private messages: number

  /**
   * Sets up empty counters, add it first in each pipeline
   * @param options timing switch
   */
  public constructor(options: MetricsOptions = {}) {
    super()

    this.latency = options.timing === true ? new LatencyTracker() : null
    this.live = new Set<Channel>()
    this.last = {
      at: performance.now(),
      bytesRead: 0,
      bytesWritten: 0,
      messagesRead: 0,
    }
    this.opened = 0
    this.closed = 0
    this.leftRead = 0
    this.leftWritten = 0
    this.messages = 0
  }

  /**
   * Picks up a channel that was already open
   * @param context its pipeline slot
   */
  public handlerAdded(context: HandlerContext): void {
    if (context.channel.isActive) this.join(context.channel)
  }

  /**
   * Stops watching the channel
   * @param context its pipeline slot
   */
  public handlerRemoved(context: HandlerContext): void {
    this.leave(context.channel)
  }

  /**
   * Counts a new channel
   * @param context the channel's context
   */
  public override channelActive(context: HandlerContext): void {
    this.join(context.channel)

    context.fireChannelActive()
  }

  /**
   * Moves a closed channel's bytes into the totals
   * @param context the channel's context
   */
  public override channelInactive(context: HandlerContext): void {
    if (this.leave(context.channel)) this.closed += 1

    context.fireChannelInactive()
  }

  /**
   * Counts the message and can time the handlers after this one
   * @param context the channel's context
   * @param message the message
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    this.messages += 1
    const latency = this.latency
    if (latency === null) {
      context.fireChannelRead(message)
      return
    }

    const start = performance.now()
    try {
      context.fireChannelRead(message)
    } finally {
      latency.record(start)
    }
  }

  /**
   * Reads every counter and starts the next rate window
   */
  public snapshot(): MetricsSnapshot {
    const now = performance.now()

    let bytesRead = this.leftRead
    let bytesWritten = this.leftWritten
    let pendingBytes = 0
    for (const channel of this.live) {
      bytesRead += channel.bytesRead
      bytesWritten += channel.bytesWritten
      pendingBytes += channel.pendingBytes
    }

    const timing = this.latency?.snapshot()
    const elapsed = now - this.last.at
    const seconds = elapsed > 0 ? elapsed / 1000 : 1
    const snapshot: MetricsSnapshot = {
      connections: this.live.size,
      opened: this.opened,
      closed: this.closed,
      bytesRead,
      bytesWritten,
      messagesRead: this.messages,
      pendingBytes,
      elapsed,
      readRate: (bytesRead - this.last.bytesRead) / seconds,
      writeRate: (bytesWritten - this.last.bytesWritten) / seconds,
      messageRate: (this.messages - this.last.messagesRead) / seconds,
      averageTime: timing?.average ?? 0,
      slowestTime: timing?.slowest ?? 0,
      latencyP50Ms: timing?.p50 ?? 0,
      latencyP95Ms: timing?.p95 ?? 0,
      latencyP99Ms: timing?.p99 ?? 0,
    }

    this.last.at = now
    this.last.bytesRead = bytesRead
    this.last.bytesWritten = bytesWritten
    this.last.messagesRead = this.messages
    return snapshot
  }

  /**
   * Renders current metrics in Prometheus text exposition format
   * @param options metric name prefix and static labels
   */
  public prometheus(options: PrometheusOptions = {}): string {
    let bytesRead = this.leftRead
    let bytesWritten = this.leftWritten
    let pendingBytes = 0
    for (const channel of this.live) {
      bytesRead += channel.bytesRead
      bytesWritten += channel.bytesWritten
      pendingBytes += channel.pendingBytes
    }

    const reading: MetricsReading = {
      connections: this.live.size,
      opened: this.opened,
      closed: this.closed,
      bytesRead,
      bytesWritten,
      messagesRead: this.messages,
      pendingBytes,
      percentiles: this.latency === null ? null : this.latency.current(),
    }

    return PrometheusFormatter.shared.format(reading, options)
  }

  /**
   * Starts watching a channel
   * @param channel one to watch
   */
  private join(channel: Channel): void {
    if (this.live.has(channel)) return

    this.live.add(channel)
    this.opened += 1
  }

  /**
   * Stops watching, false if it wasn't
   * @param channel one to drop
   */
  private leave(channel: Channel): boolean {
    if (!this.live.delete(channel)) return false

    this.leftRead += channel.bytesRead
    this.leftWritten += channel.bytesWritten
    return true
  }
}
