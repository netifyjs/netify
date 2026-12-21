import type { HandlerContext } from '../../../channel/context/index.ts'
import { HttpHeaders } from '../../http/headers/headers/index.ts'
import { FullHttpRequest } from '../../http/message/full/request/index.ts'
import { FullHttpResponse } from '../../http/message/full/response/index.ts'
import { HttpMethod } from '../../http/method/index.ts'
import { WebSocketFrameDecoder } from '../decoder/decoder/index.ts'
import { WebSocketFrameEncoder } from '../encoder/encoder/index.ts'
import { HandshakeError } from '../error/handshake/index.ts'
import { WebSocketHandshakeComplete } from '../handshake/index.ts'
import { WebSocketKey } from '../key/index.ts'
import { WebSocketProtocolHandler } from '../protocol/index.ts'
import { WebSocketUpgrade } from '../upgrade/index.ts'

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
   * Added to the upgrade request
   */
  readonly headers?: HttpHeaders

  /**
   * Payload cap for inbound frames, 64 KiB by default
   */
  readonly maxFramePayloadLength?: number

  /**
   * Cumulative payload cap across fragmented messages, 16x frame cap by default
   */
  readonly maxMessagePayloadLength?: number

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
 * Sends the upgrade request once connected and runs the protocol after the 101
 * @class
 */
export class WebSocketClientProtocolHandler extends WebSocketProtocolHandler {
  /**
   * Parsed server URL
   */
  private readonly target: URL

  /**
   * Subprotocols to ask for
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
   * Cumulative message cap passed on to the frame decoder, or null
   */
  private readonly maxMessagePayloadLength: number | null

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
    const settings = typeof options === 'string' ? { uri: options } : options
    super(false, {
      /**
       * Forward or answer Ping frames automatically
       */
      autoPong: settings.autoPong ?? true,
    })

    this.target = WebSocketClientProtocolHandler.parse(settings.uri)
    this.subprotocols = settings.subprotocols ?? []
    this.headers = settings.headers ?? new HttpHeaders()
    this.maxFramePayloadLength =
      settings.maxFramePayloadLength ??
      WebSocketFrameDecoder.defaultMaxFramePayloadLength
    this.maxMessagePayloadLength = settings.maxMessagePayloadLength ?? null
    this.inPlace = settings.inPlace ?? true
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
  public override channelActive(context: HandlerContext): void {
    context.fireChannelActive()

    this.key = new WebSocketKey()
    context.writeAndFlush(this.request())
  }

  /**
   * Checks the 101 and upgrades, closing and throwing if it's wrong
   * @param context the handler's context
   * @param message usually a FullHttpResponse
   */
  protected readMessage(context: HandlerContext, message: unknown): void {
    if (this.upgraded || !(message instanceof FullHttpResponse)) {
      context.fireChannelRead(message)
      return
    }

    const reason = this.refusal(message)
    if (reason !== null) {
      void context.close()
      throw new HandshakeError(reason)
    }

    this.upgrade(context, message)
  }

  /**
   * GET with the key, version 13 and any extra headers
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
   * Needs 101, the right Upgrade and Connection, a matching accept key and a subprotocol that was offered
   * @param response reply to the upgrade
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
    if (headers.has('sec-websocket-extensions')) {
      return 'Extensions are unexpected'
    }

    const protocols = headers.getAll('sec-websocket-protocol')
    if (protocols.length > 1) return 'Subprotocol is unexpected'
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
  private upgrade(context: HandlerContext, response: FullHttpResponse): void {
    const subprotocol = response.headers.get('sec-websocket-protocol')?.trim()

    const upgrade = new WebSocketUpgrade(context.pipeline)
    upgrade.install(
      new WebSocketFrameDecoder({
        /**
         * Servers send unmasked frames
         */
        expectMaskedFrames: false,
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
         * Clients mask their frames
         */
        maskPayload: true,
      }),
    )
    this.upgraded = true
    context.fireUserEventTriggered(
      new WebSocketHandshakeComplete(
        `${this.target.pathname}${this.target.search}`,
        response.headers,
        subprotocol ?? null,
      ),
    )
    upgrade.release()
  }
}
