import type { HeadersInit, Server } from 'bun'

import type { Logger } from '../../logger/index.ts'
import type { WebSocketChannel } from '../channel/index.ts'
import type { WebSocketState } from '../transport/index.ts'

/**
 * What the upgrade hook decided
 */
export type UpgradeVerdict =
  | {
      /**
       * Let the client in
       */
      readonly accept: true

      /**
       * Data kept with the channel
       */
      readonly data?: unknown

      /**
       * Extra headers on the 101
       */
      readonly headers?: HeadersInit
    }
  | {
      /**
       * Turn the client away
       */
      readonly accept: false

      /**
       * HTTP status to answer with
       */
      readonly status?: number
    }

/**
 * Vets a request before the upgrade
 */
export type UpgradeHandler = (
  request: Request,
) => UpgradeVerdict | Promise<UpgradeVerdict>

/**
 * Rules for each request
 */
export type UpgradeGateOptions = {
  /**
   * Path that upgrades, or null
   */
  readonly path: string | null

  /**
   * Open connections allowed at once
   */
  readonly maxConnections: number

  /**
   * Upgrade hook, or null
   */
  readonly upgrade: UpgradeHandler | null

  /**
   * Hears about a hook that threw
   */
  readonly logger: Logger

  /**
   * Every open channel
   */
  readonly children: ReadonlySet<WebSocketChannel>
}

/**
 * Decides which HTTP requests get upgraded to a WebSocket
 * @class
 */
export class UpgradeGate {
  /**
   * Path, limit, hook and logger
   */
  private readonly options: UpgradeGateOptions

  /**
   * Requests waiting on the hook
   */
  private pending: number

  /**
   * Starts with nothing pending
   * @param options path, limit, hook and logger
   */
  public constructor(options: UpgradeGateOptions) {
    this.options = options
    this.pending = 0
  }

  /**
   * Upgrades matching requests, refuses the rest
   * @param request incoming request
   * @param server server to upgrade on
   */
  public handle(
    request: Request,
    server: Server<WebSocketState>,
  ): Response | undefined | Promise<Response | undefined> {
    const { path, maxConnections, upgrade, children } = this.options

    const url = new URL(request.url)
    if (path !== null && url.pathname !== path) {
      return new Response(null, { status: 404 })
    }

    if (children.size + this.pending >= maxConnections) {
      return new Response(null, { status: 503 })
    }

    if (upgrade === null) {
      return UpgradeGate.accept(request, server, url, null, null)
    }

    return this.decide(request, server, url, upgrade)
  }

  /**
   * Asks the upgrade hook
   * @param request incoming request
   * @param server server to upgrade on
   * @param url the parsed request URL
   * @param upgrade hook to ask
   */
  private async decide(
    request: Request,
    server: Server<WebSocketState>,
    url: URL,
    upgrade: UpgradeHandler,
  ): Promise<Response | undefined> {
    this.pending += 1

    let verdict: UpgradeVerdict
    try {
      verdict = await upgrade(request)
    } catch (error) {
      this.options.logger.warn({ err: error }, 'Upgrade hook failed')
      return new Response(null, { status: 500 })
    } finally {
      this.pending -= 1
    }

    if (!verdict.accept) {
      return new Response(null, { status: verdict.status ?? 403 })
    }

    return UpgradeGate.accept(
      request,
      server,
      url,
      verdict.data ?? null,
      verdict.headers ?? null,
    )
  }

  /**
   * Upgrades with the hook's data
   * @param request incoming request
   * @param server server to upgrade on
   * @param url the parsed request URL
   * @param data whatever the hook attached, or null
   * @param headers extra response headers, or null
   */
  private static accept(
    request: Request,
    server: Server<WebSocketState>,
    url: URL,
    data: unknown,
    headers: HeadersInit | null,
  ): Response | undefined {
    const upgraded = server.upgrade(request, {
      /**
       * Filled in as the socket opens
       */
      data: {
        channel: null,
        uri: url.pathname + url.search,
        headers: request.headers,
        subprotocol: UpgradeGate.subprotocolOf(request, headers),
        data,
      },
      ...(headers === null ? {} : { headers }),
    })
    return upgraded ? undefined : new Response(null, { status: 400 })
  }

  /**
   * Subprotocol the 101 will name, or null
   * @param request incoming request
   * @param headers extra response headers, or null
   */
  private static subprotocolOf(
    request: Request,
    headers: HeadersInit | null,
  ): string | null {
    const chosen =
      headers === null
        ? null
        : new Headers(headers).get('sec-websocket-protocol')
    if (chosen !== null) return chosen

    const offered = request.headers.get('sec-websocket-protocol')
    const first = offered?.split(',')[0]?.trim() ?? ''
    return first === '' ? null : first
  }
}
