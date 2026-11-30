import { HttpHeaders } from '../../http/headers/index.ts'
import { FullHttpRequest } from '../../http/message/full/request/index.ts'
import { FullHttpResponse } from '../../http/message/full/response/index.ts'
import { HttpMethod } from '../../http/method/index.ts'
import { WebSocketFrameDecoder } from '../decoder/index.ts'
import { WebSocketFrameEncoder } from '../encoder/index.ts'
import { HandshakeError } from '../error/index.ts'
import { WebSocketHandshakeComplete } from '../handshake/index.ts'
import { WebSocketKey } from '../key/index.ts'
import { WebSocketProtocolHandler } from '../protocol/index.ts'
import { WebSocketUpgrade } from '../upgrade/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * Settings for WebSocketClientProtocolHandler
 */
export type WebSocketClientOptions = {
  /**
   * Server URL, ws, wss, http and https all work
   */
  readonly uri: string

  /**
   * Subprotocols to ask for, in order of preference
   */
  readonly subprotocols?: readonly string[]

  /**
   * Added to the upgrade request, handy for auth or cookies
   */
  readonly headers?: HttpHeaders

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
 * Sends the upgrade request once connected and runs the protocol after the 101
 * @class
 */
export class WebSocketClientProtocolHandler extends WebSocketProtocolHandler {
  /**
   * Parsed server URL
   */
  private readonly target: URL

  /**
   * Subprotocols we ask for
   */
  private readonly subprotocols: readonly string[]

  /**
   * Caller's extra upgrade headers
   */
  private readonly headers: HttpHeaders

  /**
   * Passed on to the frame decoder
   */
  private readonly maxFramePayloadLength: number

  /**
   * Decode frames in place
   */
  private readonly inPlace: boolean

  /**
   * Fresh for each connection, checked against Sec-WebSocket-Accept
   */
  private key: WebSocketKey

  /**
   * Once set, responses pass straight through
   */
  private upgraded: boolean

  /**
   * Sets up the handler from a URL or full options
   * @param options a URL on its own, or full options
   */
  public constructor(options: WebSocketClientOptions | string) {
    super(false)

    const settings = typeof options === 'string' ? { uri: options } : options
    this.target = WebSocketClientProtocolHandler.parse(settings.uri)
    this.subprotocols = settings.subprotocols ?? []
    this.headers = settings.headers ?? new HttpHeaders()
    this.maxFramePayloadLength =
      settings.maxFramePayloadLength ??
      WebSocketFrameDecoder.defaultMaxFramePayloadLength
    this.inPlace = settings.inPlace ?? false
    this.key = new WebSocketKey()
    this.upgraded = false
  }

  /**
   * Parses the URL, refusing anything that isn't ws, wss, http or https
   * @param uri URL from the options
   */
  private static parse(uri: string): URL {
    let target: URL
    try {
      target = new URL(uri)
    } catch (cause) {
      throw new TypeError('Address is invalid', { cause })
    }

    if (!['ws:', 'wss:', 'http:', 'https:'].includes(target.protocol)) {
      throw new TypeError('Address is invalid')
    }

    return target
  }

  /**
   * Lets the channel go active, then sends the upgrade with a new key
   * @param context where the upgrade goes
   */
  public override async channelActive(context: HandlerContext): Promise<void> {
    await context.fireChannelActive()

    this.key = new WebSocketKey()
    await context.writeAndFlush(this.request())
  }

  /**
   * Checks the 101 and upgrades, closing and throwing if it's wrong
   * @param context the handler's context
   * @param message usually a FullHttpResponse
   */
  protected async readMessage(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (this.upgraded || !(message instanceof FullHttpResponse)) {
      await context.fireChannelRead(message)
      return
    }

    const reason = this.refusal(message)
    if (reason !== null) {
      await context.close()
      throw new HandshakeError(reason)
    }

    await this.upgrade(context, message)
  }

  /**
   * GET with our key, version 13 and any extra headers
   */
  private request(): FullHttpRequest {
    const { pathname, search, host } = this.target

    const request = new FullHttpRequest(HttpMethod.GET, `${pathname}${search}`)
    for (const [name, value] of this.headers) request.headers.add(name, value)
    request.headers
      .set('Host', host)
      .set('Upgrade', 'websocket')
      .set('Connection', 'Upgrade')
      .set('Sec-WebSocket-Key', this.key.value)
      .set('Sec-WebSocket-Version', '13')
    if (this.subprotocols.length > 0) {
      request.headers.set(
        'Sec-WebSocket-Protocol',
        this.subprotocols.join(', '),
      )
    }

    return request
  }

  /**
   * Needs 101, the right Upgrade and Connection, a matching accept key and a subprotocol we offered
   * @param response reply to our upgrade
   */
  private refusal(response: FullHttpResponse): string | null {
    const { headers } = response
    const accept = headers.get('sec-websocket-accept')?.trim()
    const subprotocol = headers.get('sec-websocket-protocol')?.trim()

    if (response.status.code !== 101) return 'Status is unexpected'
    if (!headers.hasToken('upgrade', 'websocket')) {
      return 'Upgrade header is invalid'
    }

    if (!headers.hasToken('connection', 'upgrade')) {
      return 'Connection header is invalid'
    }

    if (accept !== this.key.accept()) return 'Accept key is invalid'
    if (subprotocol !== undefined && !this.subprotocols.includes(subprotocol)) {
      return 'Subprotocol is unexpected'
    }

    return null
  }

  /**
   * Swaps in the frame codecs and fires the handshake event
   * @param context the handler's context
   * @param response the accepted 101
   */
  private async upgrade(
    context: HandlerContext,
    response: FullHttpResponse,
  ): Promise<void> {
    const subprotocol = response.headers.get('sec-websocket-protocol')?.trim()

    const upgrade = new WebSocketUpgrade(context.pipeline)
    upgrade.install(
      new WebSocketFrameDecoder({
        /**
         * Servers send unmasked frames
         */
        expectMaskedFrames: false,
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
         * Clients mask their frames
         */
        maskPayload: true,
      }),
    )
    this.upgraded = true
    await context.fireUserEventTriggered(
      new WebSocketHandshakeComplete(
        `${this.target.pathname}${this.target.search}`,
        response.headers,
        subprotocol ?? null,
      ),
    )
    await upgrade.release()
  }
}
