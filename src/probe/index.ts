import type { ServerChannel } from '../bootstrap/listener/index.ts'
import { ServerBootstrap } from '../bootstrap/server/index.ts'
import type { HandlerContext } from '../channel/context/index.ts'
import { InboundHandlerAdapter } from '../channel/handler/inbound/index.ts'
import type { Channel } from '../channel/index.ts'
import { HttpObjectAggregator } from '../codec/http/aggregator/index.ts'
import { HttpHeaders } from '../codec/http/headers/index.ts'
import { HttpContent } from '../codec/http/message/content/index.ts'
import type { FullHttpRequest } from '../codec/http/message/full/request/index.ts'
import { FullHttpResponse } from '../codec/http/message/full/response/index.ts'
import { HttpMethod } from '../codec/http/method/index.ts'
import { HttpServerCodec } from '../codec/http/server/index.ts'
import { HttpResponseStatus } from '../codec/http/status/index.ts'
import type {
  MetricsHandler,
  PrometheusOptions,
} from '../handler/metrics/index.ts'
import type { EventLoopMonitor } from '../overload/monitor/index.ts'
import type { ChannelPool, ChannelPoolStats } from '../pool/index.ts'
import type { ShardLink } from '../shard/link/index.ts'

/**
 * Readiness predicate returning true for a healthy dependency
 */
export type ProbeCheck = () => boolean | Promise<boolean>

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
}

/**
 * Rendered HTTP response payload produced by the probe router
 * @class
 */
class ProbeReply {
  /**
   * HTTP 405 status instance
   */
  private static readonly methodNotAllowed: HttpResponseStatus =
    HttpResponseStatus.valueOf(405)

  /**
   * HTTP 503 status instance
   */
  private static readonly serviceUnavailable: HttpResponseStatus =
    HttpResponseStatus.valueOf(503)

  /**
   * JSON content type header value
   */
  private static readonly jsonType: string = 'application/json'

  /**
   * Prometheus text exposition content type header value
   */
  private static readonly prometheusType: string =
    'text/plain; version=0.0.4; charset=utf-8'

  /**
   * Static liveness response
   */
  public static readonly live: ProbeReply = new ProbeReply(
    HttpResponseStatus.OK,
    ProbeReply.jsonType,
    '{"status":"ok"}\n',
    null,
  )

  /**
   * Static not found response
   */
  public static readonly notFound: ProbeReply = new ProbeReply(
    HttpResponseStatus.NOT_FOUND,
    ProbeReply.jsonType,
    '{"status":"not found"}\n',
    null,
  )

  /**
   * Static method not allowed response
   */
  public static readonly disallowed: ProbeReply = new ProbeReply(
    ProbeReply.methodNotAllowed,
    ProbeReply.jsonType,
    '{"status":"method not allowed"}\n',
    'GET, HEAD',
  )

  /**
   * HTTP status code and phrase
   */
  public readonly status: HttpResponseStatus

  /**
   * MIME type header value
   */
  public readonly contentType: string

  /**
   * UTF-8 response body text
   */
  public readonly body: string

  /**
   * Allowed methods header value, or null
   */
  public readonly allow: string | null

  /**
   * @param status HTTP status code and phrase
   * @param contentType MIME type header value
   * @param body UTF-8 response body text
   * @param allow allowed methods header value, or null
   */
  private constructor(
    status: HttpResponseStatus,
    contentType: string,
    body: string,
    allow: string | null,
  ) {
    this.status = status
    this.contentType = contentType
    this.body = body
    this.allow = allow
  }

  /**
   * Builds a readiness JSON response
   * @param ready whether every check passed
   * @param checks per-check outcomes
   */
  public static readiness(
    ready: boolean,
    checks: Readonly<Record<string, boolean>>,
  ): ProbeReply {
    return new ProbeReply(
      ready ? HttpResponseStatus.OK : ProbeReply.serviceUnavailable,
      ProbeReply.jsonType,
      `${JSON.stringify({ status: ready ? 'ok' : 'unready', checks })}\n`,
      null,
    )
  }

  /**
   * Builds a Prometheus text exposition response
   * @param body rendered metrics text
   */
  public static metrics(body: string): ProbeReply {
    return new ProbeReply(
      HttpResponseStatus.OK,
      ProbeReply.prometheusType,
      body,
      null,
    )
  }
}

/**
 * Outcome of one custom readiness check
 */
type CheckOutcome = {
  /**
   * Check name from options
   */
  readonly name: string

  /**
   * Whether the check succeeded within its deadline
   */
  readonly passed: boolean
}

/**
 * Pre-escaped Prometheus label entry
 */
type EscapedLabel = readonly [name: string, formatted: string]

/**
 * Evaluates probe routes, readiness checks and Prometheus metrics
 * @class
 */
class ProbeRouter {
  /**
   * Monitored server channels
   */
  private readonly servers: readonly ServerChannel[]

  /**
   * Monitored event loop monitors
   */
  private readonly monitors: readonly EventLoopMonitor[]

  /**
   * Monitored shard links
   */
  private readonly links: readonly ShardLink[]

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
   * Named custom readiness checks
   */
  private readonly checks: readonly (readonly [string, ProbeCheck])[]

  /**
   * Milliseconds allotted to each custom readiness check
   */
  private readonly checkTimeout: number

  /**
   * Path serving liveness probes
   */
  private readonly livePath: string

  /**
   * Path serving readiness probes
   */
  private readonly readyPath: string

  /**
   * Path serving Prometheus metrics
   */
  private readonly metricsPath: string

  /**
   * @param options validated probe configuration
   */
  public constructor(options: ProbeServerOptions) {
    this.servers = options.servers === undefined ? [] : [...options.servers]
    this.monitors = options.monitors === undefined ? [] : [...options.monitors]
    this.links = options.links === undefined ? [] : [...options.links]
    this.pools = options.pools === undefined ? [] : [...options.pools]
    this.metrics = options.metrics ?? null
    this.prometheus = ProbeRouter.snapshotPrometheus(options.prometheus)
    this.metricPrefix = this.prometheus.prefix ?? 'netify'
    const baseLabels = ProbeRouter.escapeLabels(this.prometheus.labels)
    this.monitorLabels = ProbeRouter.buildSeriesLabels(
      baseLabels,
      this.monitors.length,
      'monitor',
    )
    this.poolLabels = ProbeRouter.buildSeriesLabels(
      baseLabels,
      this.pools.length,
      'pool',
    )
    this.checks =
      options.checks === undefined ? [] : Object.entries(options.checks)
    this.checkTimeout = options.checkTimeout ?? ProbeServer.defaultCheckTimeout
    this.livePath = options.livePath ?? ProbeServer.defaultLivePath
    this.readyPath = options.readyPath ?? ProbeServer.defaultReadyPath
    this.metricsPath = options.metricsPath ?? ProbeServer.defaultMetricsPath
  }

  /**
   * Matches an HTTP request to its probe response
   * @param request decoded full HTTP request
   */
  public route(request: FullHttpRequest): ProbeReply | Promise<ProbeReply> {
    if (
      request.method !== HttpMethod.GET &&
      request.method !== HttpMethod.HEAD
    ) {
      return ProbeReply.disallowed
    }

    const queryStart = request.uri.indexOf('?')
    const path =
      queryStart === -1 ? request.uri : request.uri.slice(0, queryStart)

    if (path === this.livePath) return ProbeReply.live
    if (path === this.readyPath) return this.evaluateReadiness()
    if (path === this.metricsPath) return this.renderMetrics()

    return ProbeReply.notFound
  }

  /**
   * Evaluates built-in and custom readiness checks in parallel
   */
  private async evaluateReadiness(): Promise<ProbeReply> {
    const results = Object.create(null) as Record<string, boolean>
    let ready = true

    if (this.servers.length > 0) {
      const ok = this.servers.every(
        (server: ServerChannel): boolean => server.isOpen && !server.isDraining,
      )
      results['servers'] = ok
      if (!ok) ready = false
    }

    if (this.monitors.length > 0) {
      const ok = this.monitors.every(
        (monitor: EventLoopMonitor): boolean => !monitor.isOverloaded,
      )
      results['monitors'] = ok
      if (!ok) ready = false
    }

    if (this.links.length > 0) {
      const ok = this.links.every((link: ShardLink): boolean => link.isOpen)
      results['links'] = ok
      if (!ok) ready = false
    }

    if (this.checks.length > 0) {
      const outcomes = await Promise.all<CheckOutcome>(
        this.checks.map(
          async ([name, check]: readonly [
            string,
            ProbeCheck,
          ]): Promise<CheckOutcome> => ({
            name,
            passed: await this.runCheck(check),
          }),
        ),
      )

      for (const outcome of outcomes) {
        results[outcome.name] = outcome.passed
        if (!outcome.passed) ready = false
      }
    }

    return ProbeReply.readiness(ready, results)
  }

  /**
   * Runs one custom readiness check bounded by the configured timeout
   * @param check user readiness predicate
   */
  private async runCheck(check: ProbeCheck): Promise<boolean> {
    let pending: unknown
    try {
      pending = check()
    } catch {
      return false
    }

    if (typeof pending === 'boolean') return pending
    if (
      pending === null ||
      (typeof pending !== 'object' && typeof pending !== 'function')
    ) {
      return false
    }

    let then: unknown
    try {
      then = (pending as { readonly then?: unknown }).then
    } catch {
      return false
    }

    if (typeof then !== 'function') return false

    const timeout = Promise.withResolvers<boolean>()
    const timer = setTimeout((): void => {
      timeout.resolve(false)
    }, this.checkTimeout)
    timer.unref()

    try {
      const evaluation = Promise.resolve<unknown>(
        pending as PromiseLike<unknown>,
      )
        .then((result: unknown): boolean => result === true)
        .catch((): boolean => false)
      return await Promise.race<boolean>([evaluation, timeout.promise])
    } finally {
      clearTimeout(timer)
    }
  }

  /**
   * Renders Prometheus text output for metrics, monitors and pools
   */
  private renderMetrics(): ProbeReply {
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

    ProbeRouter.appendPoolGauge(
      lines,
      `${this.metricPrefix}_pool_total`,
      'Total channels managed or connecting',
      snapshots,
      this.poolLabels,
      (stats: ChannelPoolStats): number => stats.total,
    )
    ProbeRouter.appendPoolGauge(
      lines,
      `${this.metricPrefix}_pool_idle`,
      'Idle channels available in pool',
      snapshots,
      this.poolLabels,
      (stats: ChannelPoolStats): number => stats.idle,
    )
    ProbeRouter.appendPoolGauge(
      lines,
      `${this.metricPrefix}_pool_leased`,
      'Leased channels currently checked out',
      snapshots,
      this.poolLabels,
      (stats: ChannelPoolStats): number => stats.leased,
    )
    ProbeRouter.appendPoolGauge(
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

/**
 * Serves aggregated HTTP probe requests on one connection
 * @class
 */
class ProbeHandler extends InboundHandlerAdapter<FullHttpRequest> {
  /**
   * Maximum pipelined requests queued on one connection
   */
  private static readonly maxPending: number = 16

  /**
   * Shared probe router
   */
  private readonly router: ProbeRouter

  /**
   * Serialises replies for pipelined requests on one connection, or null
   */
  private pending: Promise<void> | null

  /**
   * Count of in-flight and queued async requests on this connection
   */
  private queued: number

  /**
   * Whether this connection is closing
   */
  private closing: boolean

  /**
   * @param router shared probe router
   */
  public constructor(router: ProbeRouter) {
    super()

    this.router = router
    this.pending = null
    this.queued = 0
    this.closing = false
  }

  /**
   * Routes one decoded HTTP request and writes its response
   * @param context pipeline slot for this connection
   * @param request decoded HTTP request
   */
  public override channelRead(
    context: HandlerContext,
    request: FullHttpRequest,
  ): void {
    if (this.closing || !context.channel.isActive) return

    if (this.pending === null) {
      const routed = this.router.route(request)
      if (!(routed instanceof Promise)) {
        ProbeHandler.respond(context, request, routed)
        return
      }

      const task = routed.then((reply: ProbeReply): void => {
        ProbeHandler.respond(context, request, reply)
      })
      this.track(context, task)
      return
    }

    if (this.queued >= ProbeHandler.maxPending) {
      this.closing = true
      void context.close()
      return
    }

    const previous = this.pending
    const task = previous.then(async (): Promise<void> => {
      if (this.closing || !context.channel.isActive) return

      const reply = await this.router.route(request)
      ProbeHandler.respond(context, request, reply)
    })
    this.track(context, task)
  }

  /**
   * Closes the connection on decoder or handler failures
   * @param context pipeline slot for this connection
   */
  public override exceptionCaught(context: HandlerContext): void {
    this.closing = true
    void context.close()
  }

  /**
   * Tracks an in-flight async reply and closes the connection on failure
   * @param context pipeline slot for this connection
   * @param task promise writing the response
   */
  private track(context: HandlerContext, task: Promise<void>): void {
    this.queued += 1
    const guarded = task.catch((): void => {
      this.closing = true
      void context.close()
    })
    this.pending = guarded
    void guarded.finally((): void => {
      this.queued -= 1
      if (this.pending === guarded) this.pending = null
    })
  }

  /**
   * Encodes and flushes one HTTP probe reply
   * @param context pipeline slot for this connection
   * @param request original HTTP request
   * @param reply status, headers and body to write
   */
  private static respond(
    context: HandlerContext,
    request: FullHttpRequest,
    reply: ProbeReply,
  ): void {
    if (!context.channel.isActive) return

    const headOnly = request.method === HttpMethod.HEAD
    const length = Buffer.byteLength(reply.body, 'utf8')
    const headers = new HttpHeaders()
    headers.set('Content-Type', reply.contentType)
    headers.set('Content-Length', length)
    if (reply.allow !== null) headers.set('Allow', reply.allow)

    const response = new FullHttpResponse(
      reply.status,
      headOnly ? HttpContent.empty : reply.body,
      request.version,
      headers,
    )
    const keepAlive = request.isKeepAlive()
    response.setKeepAlive(keepAlive)
    context.writeAndFlush(response)

    if (!keepAlive) void context.close()
  }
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
  public static readonly defaultCheckTimeout: number = 2000

  /**
   * Default liveness endpoint path
   */
  public static readonly defaultLivePath: string = '/livez'

  /**
   * Default readiness endpoint path
   */
  public static readonly defaultReadyPath: string = '/readyz'

  /**
   * Default Prometheus metrics endpoint path
   */
  public static readonly defaultMetricsPath: string = '/metrics'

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
    const listener = await new ServerBootstrap()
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
