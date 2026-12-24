import type { ServerChannel } from '../../tcp/listener/index.ts'
import type { FullHttpRequest } from '../../codec/http/message/full/request/index.ts'
import { HttpMethod } from '../../codec/http/method/index.ts'
import type { EventLoopMonitor } from '../../handler/overload/index.ts'
import type { ShardLink } from '../../shard/link/index.ts'
import type { ProbeCheck } from '../check/index.ts'
import { ProbeMetrics } from '../metrics/index.ts'
import type { ProbeServerOptions } from '../server/index.ts'
import { ProbeReply } from '../reply/index.ts'

/**
 * Outcome of one custom readiness check
 */
export type CheckOutcome = {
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
 * Evaluates probe routes, readiness checks and Prometheus metrics
 * @class
 */
export class ProbeRouter {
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
   * Prometheus metrics renderer
   */
  private readonly metrics: ProbeMetrics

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
    this.metrics = new ProbeMetrics(
      this.monitors,
      options.pools === undefined ? [] : [...options.pools],
      options.metrics ?? null,
      options.prometheus,
    )
    this.checks =
      options.checks === undefined ? [] : Object.entries(options.checks)
    this.checkTimeout = options.checkTimeout ?? ProbeRouter.defaultCheckTimeout
    this.livePath = options.livePath ?? ProbeRouter.defaultLivePath
    this.readyPath = options.readyPath ?? ProbeRouter.defaultReadyPath
    this.metricsPath = options.metricsPath ?? ProbeRouter.defaultMetricsPath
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
    if (path === this.metricsPath) return this.metrics.render()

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
      const ok = this.links.every(
        (link: ShardLink): boolean => link.isOpen && !link.members.isFenced,
      )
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
}
