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
   * Subprotocols we're happy to agree to, none by default
   */
  readonly subprotocols?: readonly string[]

  /**
   * Payload cap for inbound frames, 64 KiB by default
   */
  readonly maxFramePayloadLength?: number

  /**
   * Hand out frames as slices of the read buffer, off by default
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
   * Path we accept upgrades on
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
   * Decode frames in place
   */
  private readonly inPlace: boolean

  /**
   * Once set, requests pass straight through
   */
  private upgraded: boolean

  /**
   * Sets up the handler from a path or full options
   * @param options a path on its own, or full options
   */
  public constructor(options: WebSocketServerOptions | string) {
    super(true)

    const settings = typeof options === 'string' ? { path: options } : options
    this.path = settings.path
    this.subprotocols = settings.subprotocols ?? []
    this.maxFramePayloadLength =
      settings.maxFramePayloadLength ??
      WebSocketFrameDecoder.defaultMaxFramePayloadLength
    this.inPlace = settings.inPlace ?? false
    this.upgraded = false
  }

  /**
   * Upgrades a matching request and lets everything else through
   * @param context the handler's context
   * @param message usually a FullHttpRequest
   */
  protected async readMessage(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (
      this.upgraded ||
      !(message instanceof FullHttpRequest) ||
      !this.isUpgrade(message)
    ) {
      await context.fireChannelRead(message)
      return
    }

    await this.handshake(context, message)
  }

  /**
   * True for a websocket upgrade on our path
   * @param request full request from the aggregator
   */
  private isUpgrade(request: FullHttpRequest): boolean {
    const path = request.uri.split('?')[0]

    return (
      path === this.path && request.headers.hasToken('upgrade', 'websocket')
    )
  }

  /**
   * Sends 101 with the accept key, swaps in the frame codecs and fires the handshake event
   * @param context the handler's context
   * @param request upgrade that passed the checks
   */
  private async handshake(
    context: HandlerContext,
    request: FullHttpRequest,
  ): Promise<void> {
    const version = request.headers.get('sec-websocket-version')?.trim()
    if (version !== WebSocketServerProtocolHandler.version) {
      await this.reject(context, HttpResponseStatus.UPGRADE_REQUIRED)
      return
    }

    const reason = this.refusal(request)
    if (reason !== null) {
      await this.reject(context, HttpResponseStatus.BAD_REQUEST, reason)
      return
    }

    const key = request.headers.get('sec-websocket-key')?.trim() ?? ''
    const subprotocol = this.select(request)
    const response = new FullHttpResponse(
      HttpResponseStatus.SWITCHING_PROTOCOLS,
    )
    response.headers
      .set('Upgrade', 'websocket')
      .set('Connection', 'Upgrade')
      .set('Sec-WebSocket-Accept', new WebSocketKey(key).accept())
    if (subprotocol !== null) {
      response.headers.set('Sec-WebSocket-Protocol', subprotocol)
    }

    await context.writeAndFlush(response)

    const upgrade = new WebSocketUpgrade(context.pipeline)
    upgrade.install(
      new WebSocketFrameDecoder({
        /**
         * Clients must mask their frames
         */
        expectMaskedFrames: true,
        /**
         * Our payload cap
         */
        maxFramePayloadLength: this.maxFramePayloadLength,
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
    await context.fireUserEventTriggered(
      new WebSocketHandshakeComplete(request.uri, request.headers, subprotocol),
    )
    await upgrade.release()
  }

  /**
   * Has to be an HTTP/1.1 GET with Connection upgrade and a proper key
   * @param request upgrade to check
   */
  private refusal(request: FullHttpRequest): string | null {
    const key = request.headers.get('sec-websocket-key')?.trim() ?? ''

    if (request.method !== HttpMethod.GET) return 'Method is not allowed'
    if (!request.version.keepAliveDefault) return 'Version is unsupported'
    if (!request.headers.hasToken('connection', 'upgrade')) {
      return 'Connection header is invalid'
    }

    if (!new WebSocketKey(key).isValid) return 'Key is invalid'

    return null
  }

  /**
   * First subprotocol the client asked for that we also speak, or null
   * @param request upgrade asking for subprotocols
   */
  private select(request: FullHttpRequest): string | null {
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
   * Sends an error response and hangs up, with our version on a 426
   * @param context where the response goes
   * @param status 400 or 426, usually
   * @param reason body text, the reason phrase by default
   */
  private async reject(
    context: HandlerContext,
    status: HttpResponseStatus,
    reason = status.reasonPhrase,
  ): Promise<void> {
    const response = new FullHttpResponse(status, reason)
    response.setContentLength(response.content.readableBytes)
    response.headers.set('Connection', 'close')
    if (status.code === HttpResponseStatus.UPGRADE_REQUIRED.code) {
      response.headers.set(
        'Sec-WebSocket-Version',
        WebSocketServerProtocolHandler.version,
      )
    }

    await context.writeAndFlush(response)
    await context.close()
  }
}
