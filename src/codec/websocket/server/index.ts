import { HttpHeaders } from '../../http/headers/index.ts'
import { FullHttpResponse } from '../../http/message/full/response/index.ts'
import { FullHttpRequest } from '../../http/message/full/request/index.ts'
import { HttpMethod } from '../../http/method/index.ts'
import { HttpResponseStatus } from '../../http/status/index.ts'
import { WebSocketFrameDecoder } from '../decoder/index.ts'
import { WebSocketFrameEncoder } from '../encoder/index.ts'
import { WebSocketHandshakeComplete } from '../handshake/index.ts'
import { WebSocketKey } from '../key/index.ts'
import { WebSocketProtocolHandler } from '../protocol/index.ts'
import { WebSocketUpgrade } from '../upgrade/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * Settings for WebSocketServerProtocolHandler
 */
export type WebSocketServerOptions = {
  /**
   * Upgrades are only accepted here, the query string is ignored
   */
  readonly path: string

  /**
   * Subprotocols it agrees to, none by default
   */
  readonly subprotocols?: readonly string[]

  /**
   * Payload cap for inbound frames, 64 KiB by default
   */
  readonly maxFramePayloadLength?: number

  /**
   * Cumulative payload cap across fragmented messages, 16x frame cap by default
   */
  readonly maxMessagePayloadLength?: number

  /**
   * Allowed Origin header values or predicate, accepts any origin by default
   */
  readonly allowedOrigins?: readonly string[] | ((origin: string) => boolean)

  /**
   * Automatically reply to Ping frames with Pong, true by default
   */
  readonly autoPong?: boolean

  /**
   * Hand out frames as slices of the read buffer, on by default
   */
  readonly inPlace?: boolean
}

/**
 * Turns upgrade requests on one path into a WebSocket and runs the protocol from there
 * @class
 */
export class WebSocketServerProtocolHandler extends WebSocketProtocolHandler {
  /**
   * Only version 13 from RFC 6455
   */
  private static readonly version: string = '13'

  /**
   * Path upgrades are taken on
   */
  private readonly path: string

  /**
   * Subprotocols on offer
   */
  private readonly subprotocols: readonly string[]

  /**
   * Passed on to the frame decoder
   */
  private readonly maxFramePayloadLength: number

  /**
   * Cumulative message cap passed on to the frame decoder, or null
   */
  private readonly maxMessagePayloadLength: number | null

  /**
   * Checks the Origin header during upgrades, or null
   */
  private readonly originMatcher: ((origin: string) => boolean) | null

  /**
   * Decode frames in place
   */
  private readonly inPlace: boolean

  /**
   * Once set, requests pass straight through
   */
  private upgraded: boolean

  /**
   * Once set, later pipelined messages are dropped
   */
  private rejected: boolean

  /**
   * Sets up the handler from a path or full options
   * @param options a path on its own, or full options
   */
  public constructor(options: WebSocketServerOptions | string) {
    const settings = typeof options === 'string' ? { path: options } : options
    super(true, {
      /**
       * Forward or answer Ping frames automatically
       */
      autoPong: settings.autoPong ?? true,
    })

    this.path = settings.path
    this.subprotocols = settings.subprotocols ?? []
    this.maxFramePayloadLength =
      settings.maxFramePayloadLength ??
      WebSocketFrameDecoder.defaultMaxFramePayloadLength
    this.maxMessagePayloadLength = settings.maxMessagePayloadLength ?? null
    this.originMatcher = WebSocketServerProtocolHandler.originFilter(
      settings.allowedOrigins,
    )
    this.inPlace = settings.inPlace ?? true
    this.upgraded = false
    this.rejected = false
  }

  /**
   * Normalises an allowedOrigins list or predicate into a matcher, or null
   * @param allowed list of origins or custom check
   */
  private static originFilter(
    allowed: readonly string[] | ((origin: string) => boolean) | undefined,
  ): ((origin: string) => boolean) | null {
    if (allowed === undefined) return null
    if (typeof allowed === 'function') return allowed

    const set = new Set<string>(
      allowed.map((item: string): string => item.trim().toLowerCase()),
    )
    return (origin: string): boolean => set.has(origin.toLowerCase())
  }

  /**
   * Upgrades a matching request and lets everything else through
   * @param context the handler's context
   * @param message usually a FullHttpRequest
   */
  protected readMessage(context: HandlerContext, message: unknown): void {
    if (this.rejected) return
    if (
      this.upgraded ||
      !(message instanceof FullHttpRequest) ||
      !this.isUpgrade(message)
    ) {
      context.fireChannelRead(message)
      return
    }

    this.handshake(context, message)
  }

  /**
   * True for a websocket upgrade on the path
   * @param request full request from the aggregator
   */
  private isUpgrade(request: FullHttpRequest): boolean {
    const uri = request.uri
    const query = uri.indexOf('?')
    const path = query === -1 ? uri : uri.slice(0, query)

    return (
      path === this.path && request.headers.hasToken('upgrade', 'websocket')
    )
  }

  /**
   * Sends 101 with the accept key, swaps in the frame codecs and fires the handshake event
   * @param context the handler's context
   * @param request upgrade that passed the checks
   */
  private handshake(context: HandlerContext, request: FullHttpRequest): void {
    const rawVersion = request.headers.getOnly('sec-websocket-version')
    const version =
      typeof rawVersion === 'string' ? rawVersion.trim() : undefined
    if (version !== WebSocketServerProtocolHandler.version) {
      this.reject(context, HttpResponseStatus.UPGRADE_REQUIRED)
      return
    }

    const rawKey = request.headers.getOnly('sec-websocket-key')
    const key =
      typeof rawKey === 'string' ? new WebSocketKey(rawKey.trim()) : null
    const reason = this.refusal(request, key)
    if (reason !== null || key === null) {
      this.reject(
        context,
        HttpResponseStatus.BAD_REQUEST,
        reason ?? 'Key is invalid',
      )
      return
    }

    if (!this.isOriginAllowed(request)) {
      this.reject(context, HttpResponseStatus.FORBIDDEN)
      return
    }

    const subprotocol = this.select(request)
    const response = new FullHttpResponse(
      HttpResponseStatus.SWITCHING_PROTOCOLS,
    )
    response.headers
      .set('Upgrade', 'websocket')
      .set('Connection', 'Upgrade')
      .set('Sec-WebSocket-Accept', key.accept())
    if (subprotocol !== null) {
      response.headers.set('Sec-WebSocket-Protocol', subprotocol)
    }

    context.writeAndFlush(response)

    const upgrade = new WebSocketUpgrade(context.pipeline)
    upgrade.install(
      new WebSocketFrameDecoder({
        /**
         * Clients must mask their frames
         */
        expectMaskedFrames: true,
        /**
         * Payload cap
         */
        maxFramePayloadLength: this.maxFramePayloadLength,
        ...(this.maxMessagePayloadLength === null
          ? {}
          : {
              /**
               * Cumulative fragmented message cap
               */
              maxMessagePayloadLength: this.maxMessagePayloadLength,
            }),
        /**
         * Slice frames out of the read buffer
         */
        inPlace: this.inPlace,
      }),
      new WebSocketFrameEncoder({
        /**
         * Servers send unmasked frames
         */
        maskPayload: false,
      }),
    )
    this.upgraded = true
    context.fireUserEventTriggered(
      new WebSocketHandshakeComplete(request.uri, request.headers, subprotocol),
    )
    upgrade.release()
  }

  /**
   * Has to be an HTTP/1.1 GET with Host, Connection upgrade and a proper key
   * @param request upgrade to check
   * @param key parsed Sec-WebSocket-Key header, or null
   */
  private refusal(
    request: FullHttpRequest,
    key: WebSocketKey | null,
  ): string | null {
    const host = request.headers.getOnly('host')

    if (request.method !== HttpMethod.GET) return 'Method is not allowed'
    if (!request.version.keepAliveDefault) return 'Version is unsupported'
    if (typeof host !== 'string' || HttpHeaders.trim(host) === '') {
      return 'Host header is invalid'
    }

    if (request.content.readableBytes > 0) return 'Upgrade body is not allowed'
    if (!request.headers.hasToken('connection', 'upgrade')) {
      return 'Connection header is invalid'
    }

    if (key?.isValid !== true) return 'Key is invalid'

    return null
  }

  /**
   * Checks the request Origin header against allowedOrigins
   * @param request upgrade request
   */
  private isOriginAllowed(request: FullHttpRequest): boolean {
    if (this.originMatcher === null) return true

    const raw = request.headers.getOnly('origin')
    if (typeof raw !== 'string') return false

    const origin = raw.trim()
    return origin !== '' && this.originMatcher(origin)
  }

  /**
   * First subprotocol both sides speak, or null
   * @param request upgrade asking for subprotocols
   */
  private select(request: FullHttpRequest): string | null {
    if (this.subprotocols.length === 0) return null

    const requested = request.headers
      .getAll('sec-websocket-protocol')
      .flatMap((value: string): string[] => value.split(','))
      .map((value: string): string => value.trim())

    return (
      requested.find((value: string): boolean =>
        this.subprotocols.includes(value),
      ) ?? null
    )
  }

  /**
   * Sends an error response and hangs up, with the version on a 426
   * @param context where the response goes
   * @param status 400 or 426, usually
   * @param reason body text, the reason phrase by default
   */
  private reject(
    context: HandlerContext,
    status: HttpResponseStatus,
    reason = status.reasonPhrase,
  ): void {
    this.rejected = true
    const response = new FullHttpResponse(status, reason)
    response.setContentLength(response.content.readableBytes)
    response.headers.set('Connection', 'close')
    if (status.code === HttpResponseStatus.UPGRADE_REQUIRED.code) {
      response.headers.set(
        'Sec-WebSocket-Version',
        WebSocketServerProtocolHandler.version,
      )
    }

    context.writeAndFlush(response)
    void context.close()
  }
}
