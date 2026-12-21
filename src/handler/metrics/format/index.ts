import type { MetricsReading } from '../reading/index.ts'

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
 * Formats metric readings into Prometheus text exposition output
 * @class
 */
export class PrometheusFormatter {
  /**
   * Shared singleton instance
   */
  public static readonly shared: PrometheusFormatter = new PrometheusFormatter()

  /**
   * Valid Prometheus metric prefix pattern
   */
  private readonly prefixPattern: RegExp

  /**
   * Valid Prometheus label name pattern
   */
  private readonly labelPattern: RegExp

  /**
   * Prevents external instantiation
   */
  private constructor() {
    this.prefixPattern = /^[a-zA-Z_:][a-zA-Z0-9_:]*$/
    this.labelPattern = /^[a-zA-Z_][a-zA-Z0-9_]*$/
  }

  /**
   * Renders a reading as Prometheus exposition text
   * @param reading counters and optional percentiles
   * @param options metric prefix and static labels
   */
  public format(
    reading: MetricsReading,
    options: PrometheusOptions = {},
  ): string {
    const prefix = options.prefix ?? 'netify'
    if (!this.prefixPattern.test(prefix)) {
      throw new RangeError('Metric prefix is invalid')
    }

    const labelText = this.formatLabels(options.labels)
    const lines: string[] = []
    this.appendMetric(
      lines,
      `${prefix}_connections`,
      'gauge',
      'Open connections',
      labelText,
      reading.connections,
    )
    this.appendMetric(
      lines,
      `${prefix}_connections_opened_total`,
      'counter',
      'Connections opened',
      labelText,
      reading.opened,
    )
    this.appendMetric(
      lines,
      `${prefix}_connections_closed_total`,
      'counter',
      'Connections closed',
      labelText,
      reading.closed,
    )
    this.appendMetric(
      lines,
      `${prefix}_bytes_read_total`,
      'counter',
      'Bytes read',
      labelText,
      reading.bytesRead,
    )
    this.appendMetric(
      lines,
      `${prefix}_bytes_written_total`,
      'counter',
      'Bytes written',
      labelText,
      reading.bytesWritten,
    )
    this.appendMetric(
      lines,
      `${prefix}_messages_read_total`,
      'counter',
      'Messages read',
      labelText,
      reading.messagesRead,
    )
    this.appendMetric(
      lines,
      `${prefix}_pending_bytes`,
      'gauge',
      'Outbound bytes queued',
      labelText,
      reading.pendingBytes,
    )

    if (reading.percentiles !== null) {
      const [p50, p95, p99] = reading.percentiles
      this.appendMetric(
        lines,
        `${prefix}_latency_p50_ms`,
        'gauge',
        'Median message latency in milliseconds',
        labelText,
        p50,
      )
      this.appendMetric(
        lines,
        `${prefix}_latency_p95_ms`,
        'gauge',
        '95th percentile message latency in milliseconds',
        labelText,
        p95,
      )
      this.appendMetric(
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
  private formatLabels(
    labels: Readonly<Record<string, string>> | undefined,
  ): string {
    if (labels === undefined) return ''

    const entries = Object.entries(labels)
    if (entries.length === 0) return ''

    const parts: string[] = []
    for (const [key, value] of entries) {
      if (!this.labelPattern.test(key)) {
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
  private appendMetric(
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
}
