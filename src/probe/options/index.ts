import type { ServerChannel } from '../../bootstrap/listener/index.ts'
import type {
  MetricsHandler,
  PrometheusOptions,
} from '../../handler/metrics/index.ts'
import type { EventLoopMonitor } from '../../overload/monitor/index.ts'
import type { ChannelPool } from '../../pool/index.ts'
import type { ShardLink } from '../../shard/link/index.ts'
import type { ProbeCheck } from '../check/index.ts'

/**
 * Settings for the internal HTTP probe server
 */
export type ProbeServerOptions = {
  /**
   * Interface to bind, 127.0.0.1 by default
   */
  readonly hostname?: string

  /**
   * TCP port to bind, 0 for an OS assigned port
   */
  readonly port: number

  /**
   * Server listeners watched for open and non-draining state
   */
  readonly servers?: readonly ServerChannel[]

  /**
   * Event loop monitors watched for overload and exported as metrics
   */
  readonly monitors?: readonly EventLoopMonitor[]

  /**
   * Shard links watched for open state
   */
  readonly links?: readonly ShardLink[]

  /**
   * Channel pools exported as Prometheus gauges
   */
  readonly pools?: readonly ChannelPool[]

  /**
   * Pipeline metrics handler exported on the metrics route
   */
  readonly metrics?: MetricsHandler

  /**
   * Prefix and static labels for Prometheus output
   */
  readonly prometheus?: PrometheusOptions

  /**
   * Named readiness checks evaluated on every readiness request
   */
  readonly checks?: Readonly<Record<string, ProbeCheck>>

  /**
   * Milliseconds each custom check gets before reporting unready, 2000 by default
   */
  readonly checkTimeout?: number

  /**
   * Liveness endpoint path, /livez by default
   */
  readonly livePath?: string

  /**
   * Readiness endpoint path, /readyz by default
   */
  readonly readyPath?: string

  /**
   * Prometheus metrics endpoint path, /metrics by default
   */
  readonly metricsPath?: string

  /**
   * Maximum concurrent connections, 256 by default
   */
  readonly maxConnections?: number

  /**
   * Maximum concurrent connections per peer address, 64 by default
   */
  readonly maxConnectionsPerAddress?: number
}
