import type {
  MetricsHandler,
  PrometheusOptions,
} from '../../handler/metrics/index.ts'
import type { EventLoopMonitor } from '../../handler/overload/index.ts'
import type { ChannelPool, ChannelPoolStats } from '../../tcp/pool/index.ts'
import { ProbeReply } from '../reply/index.ts'

/**
 * Pre-escaped Prometheus label entry
 */
export type EscapedLabel = readonly [name: string, formatted: string]

/**
 * Renders Prometheus text exposition for metrics, monitors and pools
 * @class
 */
export class ProbeMetrics {
  /**
   * Monitored event loop monitors
   */
  private readonly monitors: readonly EventLoopMonitor[]

  /**
   * Exported channel pools
   */
  private readonly pools: readonly ChannelPool[]

  /**
   * Exported metrics handler, or null
   */
  private readonly metrics: MetricsHandler | null

  /**
   * Frozen Prometheus formatting options
   */
  private readonly prometheus: PrometheusOptions

  /**
   * Snapshotted Prometheus metric prefix
   */
  private readonly metricPrefix: string

  /**
   * Pre-formatted label blocks for each monitor
   */
  private readonly monitorLabels: readonly string[]

  /**
   * Pre-formatted label blocks for each channel pool
   */
  private readonly poolLabels: readonly string[]

  /**
   * @param monitors watched event loop monitors
   * @param pools exported channel pools
   * @param metrics pipeline metrics handler, or null
   * @param prometheus prefix and static labels
   */
  public constructor(
    monitors: readonly EventLoopMonitor[],
    pools: readonly ChannelPool[],
    metrics: MetricsHandler | null,
    prometheus: PrometheusOptions | undefined,
  ) {
    this.monitors = [...monitors]
    this.pools = [...pools]
    this.metrics = metrics
    this.prometheus = ProbeMetrics.snapshotPrometheus(prometheus)
    this.metricPrefix = this.prometheus.prefix ?? 'netify'

    const baseLabels = ProbeMetrics.escapeLabels(this.prometheus.labels)
    this.monitorLabels = ProbeMetrics.buildSeriesLabels(
      baseLabels,
      this.monitors.length,
      'monitor',
    )
    this.poolLabels = ProbeMetrics.buildSeriesLabels(
      baseLabels,
      this.pools.length,
      'pool',
    )
  }

  /**
   * Renders Prometheus text output for metrics, monitors and pools
   */
  public render(): ProbeReply {
    if (
      this.metrics === null &&
      this.monitors.length === 0 &&
      this.pools.length === 0
    ) {
      return ProbeReply.notFound
    }

    const lines: string[] = []
    if (this.metrics !== null) {
      lines.push(this.metrics.prometheus(this.prometheus).trimEnd())
    }

    if (this.monitors.length > 0) {
      this.appendMonitorMetrics(lines)
    }

    if (this.pools.length > 0) {
      this.appendPoolMetrics(lines)
    }

    return ProbeReply.metrics(`${lines.join('\n')}\n`)
  }

  /**
   * Appends event loop lag and overload gauges for all configured monitors
   * @param lines output lines buffer
   */
  private appendMonitorMetrics(lines: string[]): void {
    const lagName = `${this.metricPrefix}_event_loop_lag_ms`
    lines.push(`# HELP ${lagName} Smoothed event loop lag in milliseconds`)
    lines.push(`# TYPE ${lagName} gauge`)

    for (let index = 0; index < this.monitors.length; index++) {
      const monitor = this.monitors[index]
      if (monitor === undefined) continue

      const labels = this.monitorLabels[index] ?? ''
      lines.push(`${lagName}${labels} ${String(monitor.lagMs)}`)
    }

    const overloadName = `${this.metricPrefix}_overloaded`
    lines.push(`# HELP ${overloadName} Event loop overload state`)
    lines.push(`# TYPE ${overloadName} gauge`)

    for (let index = 0; index < this.monitors.length; index++) {
      const monitor = this.monitors[index]
      if (monitor === undefined) continue

      const labels = this.monitorLabels[index] ?? ''
      lines.push(`${overloadName}${labels} ${monitor.isOverloaded ? '1' : '0'}`)
    }
  }

  /**
   * Appends connection count gauges for all configured channel pools
   * @param lines output lines buffer
   */
  private appendPoolMetrics(lines: string[]): void {
    const snapshots = this.pools.map(
      (pool: ChannelPool): ChannelPoolStats => pool.stats,
    )

    ProbeMetrics.appendPoolGauge(
      lines,
      `${this.metricPrefix}_pool_total`,
      'Total channels managed or connecting',
      snapshots,
      this.poolLabels,
      (stats: ChannelPoolStats): number => stats.total,
    )
    ProbeMetrics.appendPoolGauge(
      lines,
      `${this.metricPrefix}_pool_idle`,
      'Idle channels available in pool',
      snapshots,
      this.poolLabels,
      (stats: ChannelPoolStats): number => stats.idle,
    )
    ProbeMetrics.appendPoolGauge(
      lines,
      `${this.metricPrefix}_pool_leased`,
      'Leased channels currently checked out',
      snapshots,
      this.poolLabels,
      (stats: ChannelPoolStats): number => stats.leased,
    )
    ProbeMetrics.appendPoolGauge(
      lines,
      `${this.metricPrefix}_pool_waiting`,
      'Callers waiting to acquire a channel',
      snapshots,
      this.poolLabels,
      (stats: ChannelPoolStats): number => stats.waiting,
    )
  }

  /**
   * Appends one gauge family across every pool snapshot
   * @param lines output lines buffer
   * @param name full metric name
   * @param help short description
   * @param snapshots pool counter snapshots
   * @param seriesLabels pre-formatted label blocks per pool
   * @param pick selects the counter value from a snapshot
   */
  private static appendPoolGauge(
    lines: string[],
    name: string,
    help: string,
    snapshots: readonly ChannelPoolStats[],
    seriesLabels: readonly string[],
    pick: (stats: ChannelPoolStats) => number,
  ): void {
    lines.push(`# HELP ${name} ${help}`)
    lines.push(`# TYPE ${name} gauge`)

    for (let index = 0; index < snapshots.length; index++) {
      const stats = snapshots[index]
      if (stats === undefined) continue

      const labels = seriesLabels[index] ?? ''
      lines.push(`${name}${labels} ${String(pick(stats))}`)
    }
  }

  /**
   * Snapshots Prometheus prefix and labels
   * @param options caller formatting options
   */
  private static snapshotPrometheus(
    options: PrometheusOptions | undefined,
  ): PrometheusOptions {
    const prefix = options?.prefix ?? 'netify'
    const sourceLabels = options?.labels
    if (sourceLabels === undefined) {
      return Object.freeze<PrometheusOptions>({
        /**
         * Metric name prefix
         */
        prefix,
      })
    }

    const copiedLabels: Record<string, string> = {}
    for (const [key, value] of Object.entries(sourceLabels)) {
      copiedLabels[key] = value
    }

    return Object.freeze<PrometheusOptions>({
      /**
       * Metric name prefix
       */
      prefix,
      /**
       * Frozen static labels
       */
      labels: Object.freeze<Record<string, string>>(copiedLabels),
    })
  }

  /**
   * Escapes static Prometheus label entries
   * @param labels static labels from options
   */
  private static escapeLabels(
    labels: Readonly<Record<string, string>> | undefined,
  ): readonly EscapedLabel[] {
    if (labels === undefined) return []

    const entries: EscapedLabel[] = []
    for (const [key, value] of Object.entries(labels)) {
      const escaped = value
        .replaceAll('\\', '\\\\')
        .replaceAll('"', '\\"')
        .replaceAll('\n', '\\n')
      entries.push([key, `${key}="${escaped}"`])
    }

    return entries
  }

  /**
   * Pre-builds formatted label blocks for one metric group
   * @param base pre-escaped static labels
   * @param count watched instance count
   * @param indexKey label name for multi-instance series
   */
  private static buildSeriesLabels(
    base: readonly EscapedLabel[],
    count: number,
    indexKey: string,
  ): readonly string[] {
    if (count === 0) return []

    const baseParts = base.map((entry: EscapedLabel): string => entry[1])
    if (count === 1) {
      return [baseParts.length === 0 ? '' : `{${baseParts.join(',')}}`]
    }

    const existingIndex = base.findIndex(
      (entry: EscapedLabel): boolean => entry[0] === indexKey,
    )
    const labels: string[] = []
    for (let index = 0; index < count; index++) {
      const extraPart = `${indexKey}="${String(index)}"`
      const parts =
        existingIndex === -1
          ? [...baseParts, extraPart]
          : baseParts.map((part: string, position: number): string =>
              position === existingIndex ? extraPart : part,
            )
      labels.push(`{${parts.join(',')}}`)
    }

    return labels
  }
}
