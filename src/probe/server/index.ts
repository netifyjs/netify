import type { ServerChannel } from '../../tcp/listener/index.ts'
import { ServerBootstrap } from '../../tcp/server/index.ts'
import type { Channel } from '../../channel/index.ts'
import { HttpObjectAggregator } from '../../codec/http/aggregator/index.ts'
import { HttpServerCodec } from '../../codec/http/server/index.ts'
import { ProbeHandler } from '../handler/index.ts'
import { ProbeRouter } from '../router/index.ts'
import type {
  MetricsHandler,
  PrometheusOptions,
} from '../../handler/metrics/index.ts'
import type { EventLoopMonitor } from '../../handler/overload/index.ts'
import type { ChannelPool } from '../../tcp/pool/index.ts'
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

/**
 * Internal HTTP admin server for liveness, readiness and Prometheus metrics
 * @class
 */
export class ProbeServer {
  /**
   * Default bind interface
   */
  public static readonly defaultHostname: string = '127.0.0.1'

  /**
   * Default timeout per custom readiness check in milliseconds
   */
  public static readonly defaultCheckTimeout: number =
    ProbeRouter.defaultCheckTimeout

  /**
   * Default liveness endpoint path
   */
  public static readonly defaultLivePath: string = ProbeRouter.defaultLivePath

  /**
   * Default readiness endpoint path
   */
  public static readonly defaultReadyPath: string = ProbeRouter.defaultReadyPath

  /**
   * Default Prometheus metrics endpoint path
   */
  public static readonly defaultMetricsPath: string =
    ProbeRouter.defaultMetricsPath

  /**
   * Default concurrent connection cap
   */
  public static readonly defaultMaxConnections: number = 256

  /**
   * Default concurrent connection cap per peer address
   */
  public static readonly defaultMaxConnectionsPerAddress: number = 64

  /**
   * Maximum HTTP request body accepted by the aggregator
   */
  private static readonly maxContentLength: number = 8192

  /**
   * Idle keep-alive timeout for probe connections in milliseconds
   */
  private static readonly keepAliveTimeout: number = 30_000

  /**
   * Maximum delay accepted by setTimeout
   */
  private static readonly maxCheckTimeout: number = 2_147_483_647

  /**
   * Forbidden readiness check keys
   */
  private static readonly forbiddenCheckNames: ReadonlySet<string> =
    new Set<string>([
      '__proto__',
      'constructor',
      'prototype',
      'servers',
      'monitors',
      'links',
    ])

  /**
   * Valid Prometheus metric prefix pattern
   */
  private static readonly prefixPattern: RegExp = /^[a-zA-Z_:][a-zA-Z0-9_:]*$/

  /**
   * Valid Prometheus label name pattern
   */
  private static readonly labelPattern: RegExp = /^[a-zA-Z_][a-zA-Z0-9_]*$/

  /**
   * Underlying TCP listener
   */
  private readonly listener: ServerChannel

  /**
   * @param listener bound HTTP server channel
   */
  private constructor(listener: ServerChannel) {
    this.listener = listener
  }

  /**
   * Starts the HTTP probe server and resolves once bound
   * @param options bind settings, watched components and custom checks
   */
  public static async start(options: ProbeServerOptions): Promise<ProbeServer> {
    const reason = ProbeServer.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const router = new ProbeRouter(options)
    const hostname = options.hostname ?? ProbeServer.defaultHostname
    const maxConnections =
      options.maxConnections ?? ProbeServer.defaultMaxConnections
    const maxConnectionsPerAddress =
      options.maxConnectionsPerAddress ??
      ProbeServer.defaultMaxConnectionsPerAddress
    const listener = await new ServerBootstrap()
      .options({
        /**
         * Cap total concurrent probe connections
         */
        maxConnections,
        /**
         * Cap concurrent probe connections per peer address
         */
        maxConnectionsPerAddress,
      })
      .childHandler((channel: Channel): void => {
        channel.pipeline
          .addLast<HttpServerCodec>(
            'http',
            new HttpServerCodec({
              /**
               * Idle keep-alive timeout in milliseconds
               */
              keepAliveTimeout: ProbeServer.keepAliveTimeout,
            }),
          )
          .addLast<HttpObjectAggregator>(
            'aggregator',
            new HttpObjectAggregator(ProbeServer.maxContentLength),
          )
          .addLast<ProbeHandler>('probe', new ProbeHandler(router))
      })
      .bind({
        /**
         * Interface to bind
         */
        hostname,
        /**
         * Port to bind
         */
        port: options.port,
      })

    return new ProbeServer(listener)
  }

  /**
   * Bound TCP port
   */
  public get port(): number {
    return this.listener.port
  }

  /**
   * Bound interface address
   */
  public get hostname(): string {
    return this.listener.hostname
  }

  /**
   * Whether the server still accepts connections
   */
  public get isOpen(): boolean {
    return this.listener.isOpen
  }

  /**
   * Stops accepting and closes every open probe connection
   */
  public async close(): Promise<void> {
    await this.listener.close()
  }

  /**
   * Reason the options are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: ProbeServerOptions): string | null {
    if (
      !Number.isInteger(options.port) ||
      options.port < 0 ||
      options.port > 65535
    ) {
      return 'Port is invalid'
    }

    const checkTimeout = options.checkTimeout ?? ProbeServer.defaultCheckTimeout
    if (
      !Number.isInteger(checkTimeout) ||
      checkTimeout < 1 ||
      checkTimeout > ProbeServer.maxCheckTimeout
    ) {
      return 'Check timeout is invalid'
    }

    const maxConnections =
      options.maxConnections ?? ProbeServer.defaultMaxConnections
    if (!Number.isInteger(maxConnections) || maxConnections < 1) {
      return 'Connection limit is invalid'
    }

    const maxConnectionsPerAddress =
      options.maxConnectionsPerAddress ??
      ProbeServer.defaultMaxConnectionsPerAddress
    if (
      !Number.isInteger(maxConnectionsPerAddress) ||
      maxConnectionsPerAddress < 1
    ) {
      return 'Per-address limit is invalid'
    }

    const paths = [
      options.livePath ?? ProbeServer.defaultLivePath,
      options.readyPath ?? ProbeServer.defaultReadyPath,
      options.metricsPath ?? ProbeServer.defaultMetricsPath,
    ]
    for (const path of paths) {
      if (path.length === 0 || !path.startsWith('/')) return 'Path is invalid'
    }

    if (options.checks !== undefined) {
      for (const name of Object.keys(options.checks)) {
        if (name.length === 0 || ProbeServer.forbiddenCheckNames.has(name)) {
          return 'Check name is invalid'
        }
      }
    }

    const prefix = options.prometheus?.prefix ?? 'netify'
    if (!ProbeServer.prefixPattern.test(prefix)) {
      return 'Metric prefix is invalid'
    }

    const labels = options.prometheus?.labels
    if (labels !== undefined) {
      for (const key of Object.keys(labels)) {
        if (!ProbeServer.labelPattern.test(key)) {
          return 'Metric label is invalid'
        }
      }
    }

    return null
  }
}
