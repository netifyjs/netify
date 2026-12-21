import { Admission } from '../../tcp/admission/index.ts'
import type {
  RuntimeHeadersInit,
  RuntimeWebSocketServer,
} from '../../runtime/types/index.ts'
import type { WebSocketState } from '../transport/index.ts'
import type { Logger } from '../../logger/index.ts'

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
   * Open connections allowed from one IP
   */
  readonly maxConnectionsPerAddress: number

  /**
   * Upgrade hook, or null
   */
  readonly upgrade: UpgradeHandler | null

  /**
   * Hears about upgrades that broke
   */
  readonly logger: Logger
}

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
      readonly headers?: RuntimeHeadersInit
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
 * Decides which HTTP requests get upgraded to a WebSocket
 * @class
 */
export class UpgradeGate {
  /**
   * Path, limit, hook and logger
   */
  private readonly options: UpgradeGateOptions

  /**
   * Connections let in and not yet gone, hook waits included
   */
  private open: number

  /**
   * Connections let in from each IP
   */
  private readonly perAddress: Map<string, number>

  /**
   * Whether the server stopped accepting upgrades
   */
  private stopped: boolean

  /**
   * Starts with nobody let in
   * @param options path, limits, hook and logger
   */
  public constructor(options: UpgradeGateOptions) {
    this.options = options
    this.open = 0
    this.perAddress = new Map<string, number>()
    this.stopped = false
  }

  /**
   * Rejects future and pending upgrades with 503
   */
  public stop(): void {
    this.stopped = true
  }

  /**
   * Frees the slot a connection held
   * @param address the peer's IP, as the gate counted it
   */
  public release(address: string): void {
    const group = Admission.groupOf(address)
    this.open -= 1
    const left = (this.perAddress.get(group) ?? 1) - 1
    if (left <= 0) this.perAddress.delete(group)
    else this.perAddress.set(group, left)
  }

  /**
   * Upgrades matching requests, refuses the rest
   * @param request incoming request
   * @param server server to upgrade on
   */
  public handle(
    request: Request,
    server: RuntimeWebSocketServer<WebSocketState>,
  ): Response | undefined | Promise<Response | undefined> {
    if (this.stopped) return new Response(null, { status: 503 })

    const { path, maxConnections, maxConnectionsPerAddress, upgrade } =
      this.options

    const url = new URL(request.url)
    if (path !== null && url.pathname !== path) {
      return new Response(null, { status: 404 })
    }

    const address = server.requestIP(request)?.address ?? ''
    const group = Admission.groupOf(address)
    if (this.open >= maxConnections) {
      return new Response(null, { status: 503 })
    }

    const fromAddress = this.perAddress.get(group) ?? 0
    if (fromAddress >= maxConnectionsPerAddress) {
      return new Response(null, { status: 429 })
    }

    this.open += 1
    this.perAddress.set(group, fromAddress + 1)
    if (upgrade === null) {
      return this.accept(request, server, url, address, null, null)
    }

    return this.decide(request, server, url, address, upgrade)
  }

  /**
   * Asks the upgrade hook
   * @param request incoming request
   * @param server server to upgrade on
   * @param url the parsed request URL
   * @param address the peer's IP
   * @param upgrade hook to ask
   */
  private async decide(
    request: Request,
    server: RuntimeWebSocketServer<WebSocketState>,
    url: URL,
    address: string,
    upgrade: UpgradeHandler,
  ): Promise<Response | undefined> {
    let verdict: UpgradeVerdict
    try {
      verdict = await upgrade(request)
    } catch (error) {
      this.release(address)
      this.options.logger.warn({ err: error }, 'Upgrade hook failed')
      return new Response(null, { status: 500 })
    }

    if (!verdict.accept) {
      this.release(address)
      return new Response(null, { status: verdict.status ?? 403 })
    }

    return this.accept(
      request,
      server,
      url,
      address,
      verdict.data ?? null,
      verdict.headers ?? null,
    )
  }

  /**
   * Upgrades with the hook's data
   * @param request incoming request
   * @param server server to upgrade on
   * @param url the parsed request URL
   * @param address the peer's IP
   * @param data whatever the hook attached, or null
   * @param headers extra response headers, or null
   */
  private accept(
    request: Request,
    server: RuntimeWebSocketServer<WebSocketState>,
    url: URL,
    address: string,
    data: unknown,
    headers: RuntimeHeadersInit | null,
  ): Response | undefined {
    if (this.stopped) {
      this.release(address)
      return new Response(null, { status: 503 })
    }

    let upgraded: boolean
    try {
      upgraded = server.upgrade(request, {
        /**
         * Filled in as the socket opens
         */
        data: {
          channel: null,
          uri: url.pathname + url.search,
          headers: request.headers,
          subprotocol: UpgradeGate.subprotocolOf(request, headers),
          data,
          address,
        },
        ...(headers === null ? {} : { headers }),
      })
    } catch (error) {
      this.release(address)
      this.options.logger.warn({ err: error }, 'Upgrade failed')
      return new Response(null, { status: 500 })
    }

    if (upgraded) return undefined

    this.release(address)
    return new Response(null, { status: 400 })
  }

  /**
   * Subprotocol the 101 will name, or null
   * @param request incoming request
   * @param headers extra response headers, or null
   */
  private static subprotocolOf(
    request: Request,
    headers: RuntimeHeadersInit | null,
  ): string | null {
    const chosen = UpgradeGate.headerValue(headers, 'sec-websocket-protocol')
    if (chosen !== null) return chosen

    const offered = request.headers.get('sec-websocket-protocol')
    const first = offered?.split(',')[0]?.trim() ?? ''
    return first === '' ? null : first
  }

  /**
   * Reads one header from a RuntimeHeadersInit value, or null
   * @param headers extra response headers, or null
   * @param name header name to look up
   */
  private static headerValue(
    headers: RuntimeHeadersInit | null,
    name: string,
  ): string | null {
    if (headers === null) return null
    if (headers instanceof Headers) return headers.get(name)

    const target = name.toLowerCase()
    const targetLength = target.length
    if (Array.isArray(headers)) {
      const pairs = headers as readonly (readonly [string, string])[]
      let matched: string | null = null
      for (const pair of pairs) {
        if (
          pair[0].length !== targetLength ||
          pair[0].toLowerCase() !== target
        ) {
          continue
        }

        const value = pair[1].trim()
        matched = matched === null ? value : `${matched}, ${value}`
      }

      return matched
    }

    const record = headers as Readonly<Record<string, string>>
    let matched: string | null = null
    for (const key in record) {
      if (
        !Object.hasOwn(record, key) ||
        key.length !== targetLength ||
        key.toLowerCase() !== target
      ) {
        continue
      }

      const raw = record[key]
      if (raw === undefined) continue

      const value = raw.trim()
      matched = matched === null ? value : `${matched}, ${value}`
    }

    return matched
  }
}
