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
