import type { Channel } from '../../channel/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'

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
 * Formatting options for Prometheus text output
 */
export type PrometheusOptions = {
  /**
   * Metric name prefix, netify by default
   */
  readonly prefix?: string

  /**
   * Static labels attached to every metric line
   */
  readonly labels?: Readonly<Record<string, string>>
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
type Totals = {
  /**
   * When it was taken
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
   * Power-of-two capacity for the latency sample ring
   */
  private static readonly sampleCapacity: number = 1024

  /**
   * Bitmask for circular indexing into the sample ring
   */
  private static readonly sampleMask: number = MetricsHandler.sampleCapacity - 1

  /**
   * Valid Prometheus metric prefix pattern
   */
  private static readonly prefixPattern: RegExp = /^[a-zA-Z_:][a-zA-Z0-9_:]*$/

  /**
   * Valid Prometheus label name pattern
   */
  private static readonly labelPattern: RegExp = /^[a-zA-Z_][a-zA-Z0-9_]*$/

  /**
   * Whether later handlers are timed
   */
  private readonly timing: boolean

  /**
   * Circular ring of recent latency samples in microseconds, or null
   */
  private readonly samples: Float64Array | null

  /**
   * Scratch buffer for sorting latency samples without allocating, or null
   */
  private readonly sorted: Float64Array | null

  /**
   * Channels open now
   */
  private readonly live: Set<Channel>

  /**
   * Totals at the last snapshot
   */
  private readonly last: Totals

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
   * Microseconds spent in later handlers since the last snapshot
   */
  private spent: number

  /**
   * Messages timed since the last snapshot
   */
  private timed: number

  /**
   * Slowest message since the last snapshot in microseconds
   */
  private slowest: number

  /**
   * Next write index in the circular sample ring
   */
  private sampleCursor: number

  /**
   * Valid samples stored in the circular ring
   */
  private sampleCount: number

  /**
   * Last computed latency percentiles in milliseconds
   */
  private lastPercentiles: readonly [number, number, number]

  /**
   * Sets up empty counters, add it first in each pipeline
   * @param options timing switch
   */
  public constructor(options: MetricsOptions = {}) {
    super()

    this.timing = options.timing ?? false
    this.samples = this.timing
      ? new Float64Array(MetricsHandler.sampleCapacity)
      : null
    this.sorted = this.timing
      ? new Float64Array(MetricsHandler.sampleCapacity)
      : null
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
    this.spent = 0
    this.timed = 0
    this.slowest = 0
    this.sampleCursor = 0
    this.sampleCount = 0
    this.lastPercentiles = [0, 0, 0]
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
    if (!this.timing) {
      context.fireChannelRead(message)
      return
    }

    const start = performance.now()
    try {
      context.fireChannelRead(message)
    } finally {
      this.record(start)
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

    const [latencyP50Ms, latencyP95Ms, latencyP99Ms] = this.percentiles()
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
      averageTime: this.timed > 0 ? this.spent / this.timed : 0,
      slowestTime: this.slowest,
      latencyP50Ms,
      latencyP95Ms,
      latencyP99Ms,
    }

    this.last.at = now
    this.last.bytesRead = bytesRead
    this.last.bytesWritten = bytesWritten
    this.last.messagesRead = this.messages
    this.spent = 0
    this.timed = 0
    this.slowest = 0
    this.sampleCursor = 0
    this.sampleCount = 0
    this.lastPercentiles = [latencyP50Ms, latencyP95Ms, latencyP99Ms]
    return snapshot
  }

  /**
   * Renders current metrics in Prometheus text exposition format
   * @param options metric name prefix and static labels
   */
  public prometheus(options: PrometheusOptions = {}): string {
    const prefix = options.prefix ?? 'netify'
    if (!MetricsHandler.prefixPattern.test(prefix)) {
      throw new RangeError('Metric prefix is invalid')
    }

    const labelText = MetricsHandler.formatLabels(options.labels)
    let bytesRead = this.leftRead
    let bytesWritten = this.leftWritten
    let pendingBytes = 0
    for (const channel of this.live) {
      bytesRead += channel.bytesRead
      bytesWritten += channel.bytesWritten
      pendingBytes += channel.pendingBytes
    }

    const lines: string[] = []
    MetricsHandler.appendMetric(
      lines,
      `${prefix}_connections`,
      'gauge',
      'Open connections',
      labelText,
      this.live.size,
    )
    MetricsHandler.appendMetric(
      lines,
      `${prefix}_connections_opened_total`,
      'counter',
      'Connections opened',
      labelText,
      this.opened,
    )
    MetricsHandler.appendMetric(
      lines,
      `${prefix}_connections_closed_total`,
      'counter',
      'Connections closed',
      labelText,
      this.closed,
    )
    MetricsHandler.appendMetric(
      lines,
      `${prefix}_bytes_read_total`,
      'counter',
      'Bytes read',
      labelText,
      bytesRead,
    )
    MetricsHandler.appendMetric(
      lines,
      `${prefix}_bytes_written_total`,
      'counter',
      'Bytes written',
      labelText,
      bytesWritten,
    )
    MetricsHandler.appendMetric(
      lines,
      `${prefix}_messages_read_total`,
      'counter',
      'Messages read',
      labelText,
      this.messages,
    )
    MetricsHandler.appendMetric(
      lines,
      `${prefix}_pending_bytes`,
      'gauge',
      'Outbound bytes queued',
      labelText,
      pendingBytes,
    )

    if (this.timing) {
      const [p50, p95, p99] =
        this.sampleCount > 0 ? this.percentiles() : this.lastPercentiles
      MetricsHandler.appendMetric(
        lines,
        `${prefix}_latency_p50_ms`,
        'gauge',
        'Median message latency in milliseconds',
        labelText,
        p50,
      )
      MetricsHandler.appendMetric(
        lines,
        `${prefix}_latency_p95_ms`,
        'gauge',
        '95th percentile message latency in milliseconds',
        labelText,
        p95,
      )
      MetricsHandler.appendMetric(
        lines,
        `${prefix}_latency_p99_ms`,
        'gauge',
        '99th percentile message latency in milliseconds',
        labelText,
        p99,
      )
    }

    return `${lines.join('\n')}\n`
  }

  /**
   * Formats optional static labels for Prometheus lines
   * @param labels static key-value labels
   */
  private static formatLabels(
    labels: Readonly<Record<string, string>> | undefined,
  ): string {
    if (labels === undefined) return ''

    const entries = Object.entries(labels)
    if (entries.length === 0) return ''

    const parts: string[] = []
    for (const [key, value] of entries) {
      if (!MetricsHandler.labelPattern.test(key)) {
        throw new RangeError('Metric label is invalid')
      }

      const escaped = value
        .replaceAll('\\', '\\\\')
        .replaceAll('"', '\\"')
        .replaceAll('\n', '\\n')
      parts.push(`${key}="${escaped}"`)
    }

    return `{${parts.join(',')}}`
  }

  /**
   * Appends HELP, TYPE and sample lines for one Prometheus metric
   * @param lines output buffer
   * @param name full metric name
   * @param kind counter or gauge
   * @param help short metric description
   * @param labels formatted label suffix
   * @param value numeric sample value
   */
  private static appendMetric(
    lines: string[],
    name: string,
    kind: 'counter' | 'gauge',
    help: string,
    labels: string,
    value: number,
  ): void {
    lines.push(`# HELP ${name} ${help}`)
    lines.push(`# TYPE ${name} ${kind}`)
    lines.push(`${name}${labels} ${String(value)}`)
  }

  /**
   * Computes p50, p95 and p99 latencies in milliseconds from the current sample ring
   */
  private percentiles(): readonly [number, number, number] {
    const samples = this.samples
    const sorted = this.sorted
    const count = this.sampleCount
    if (samples === null || sorted === null || count === 0) return [0, 0, 0]

    for (let index = 0; index < count; index++) {
      sorted[index] = samples[index] ?? 0
    }

    const view = sorted.subarray(0, count)
    view.sort()
    const pick = (quantile: number): number => {
      const rank = Math.min(
        count - 1,
        Math.max(0, Math.ceil(count * quantile) - 1),
      )
      return (view[rank] ?? 0) / 1000
    }

    return [pick(0.5), pick(0.95), pick(0.99)]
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

  /**
   * Adds one timed message
   * @param start time it began
   */
  private record(start: number): void {
    const micros = (performance.now() - start) * 1000

    this.spent += micros
    this.timed += 1
    if (micros > this.slowest) this.slowest = micros
    if (this.samples !== null) {
      this.samples[this.sampleCursor] = micros
      this.sampleCursor = (this.sampleCursor + 1) & MetricsHandler.sampleMask
      if (this.sampleCount < MetricsHandler.sampleCapacity) {
        this.sampleCount += 1
      }
    }
  }
}
