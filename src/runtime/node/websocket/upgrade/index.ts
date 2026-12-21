import type * as net from 'node:net'

import type { HandlerContext } from '../../../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../../../channel/handler/inbound/index.ts'
import type { Channel } from '../../../../channel/connection/index.ts'
import type { Outbound } from '../../../../channel/outbound/contract/index.ts'
import { HttpHeaders } from '../../../../codec/http/headers/index.ts'
import { FullHttpRequest } from '../../../../codec/http/message/full/request/index.ts'
import { FullHttpResponse } from '../../../../codec/http/message/full/response/index.ts'
import { HttpResponseStatus } from '../../../../codec/http/status/index.ts'
import { HttpVersion } from '../../../../codec/http/version/index.ts'
import { WebSocketFrameDecoder } from '../../../../codec/websocket/decoder/index.ts'
import { WebSocketFrameEncoder } from '../../../../codec/websocket/encoder/index.ts'
import { WebSocketUpgrade } from '../../../../codec/websocket/upgrade/index.ts'
import type {
  RuntimeHeadersInit,
  RuntimeWebSocketUpgradeOptions,
} from '../../../types/index.ts'
import { NodeWebSocketFrameHandler } from '../frames/index.ts'
import type { PendingUpgrade } from '../pending/index.ts'
import type { NodeWebSocketServer } from '../server/index.ts'
import { NodeWebSocketAdapter } from '../socket/index.ts'
import type { NodeChannelTransport } from '../transport/index.ts'

/**
 * Pipeline handler bridging decoded HTTP requests to fetch and WebSocket upgrade
 * @class
 */
export class NodeHttpUpgradeHandler<T> extends InboundHandlerAdapter {
  /**
   * Handshake response headers controlled exclusively by the server
   */
  private static readonly reservedHeaders: ReadonlySet<string> =
    new Set<string>(['upgrade', 'connection', 'sec-websocket-accept'])

  /**
   * Most fragments one message may come in
   */
  private static readonly maxFragments: number = 16_384

  /**
   * Owning WebSocket server
   */
  private readonly server: NodeWebSocketServer<T>

  /**
   * Underlying Netify channel
   */
  private readonly channel: Channel

  /**
   * Outbound writer backing the channel
   */
  private readonly outbound: Outbound

  /**
   * Transport adapter backing the channel
   */
  private readonly transport: NodeChannelTransport

  /**
   * Underlying Node socket
   */
  private readonly raw: net.Socket

  /**
   * Whether the listener runs TLS
   */
  private readonly secure: boolean

  /**
   * Callback invoked after upgrade to track the active WebSocket adapter
   */
  private readonly onUpgraded: (socket: NodeWebSocketAdapter<T>) => void

  /**
   * Whether a request is already being handled on this connection
   */
  private handled: boolean

  /**
   * Whether any HTTP response or 101 Switching Protocols has started writing
   */
  private responseStarted: boolean

  /**
   * @param server owning WebSocket server
   * @param channel Netify channel
   * @param outbound outbound writer beneath the channel
   * @param transport transport adapter beneath the channel
   * @param raw Node socket
   * @param secure true if TLS is active
   * @param onUpgraded registers the upgraded WebSocket adapter
   */
  public constructor(
    server: NodeWebSocketServer<T>,
    channel: Channel,
    outbound: Outbound,
    transport: NodeChannelTransport,
    raw: net.Socket,
    secure: boolean,
    onUpgraded: (socket: NodeWebSocketAdapter<T>) => void,
  ) {
    super()

    this.server = server
    this.channel = channel
    this.outbound = outbound
    this.transport = transport
    this.raw = raw
    this.secure = secure
    this.onUpgraded = onUpgraded
    this.handled = false
    this.responseStarted = false
  }

  /**
   * Runs the fetch gate on an HTTP request
   * @param context pipeline context
   * @param message decoded HTTP request
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (this.handled || !(message instanceof FullHttpRequest)) return

    this.handled = true
    void this.handleRequest(context, message)
  }

  /**
   * Closes the connection on HTTP parse errors
   */
  public override exceptionCaught(): void {
    void this.channel.close()
  }

  /**
   * Runs fetch and upgrades or replies with HTTP
   * @param context pipeline context
   * @param incoming decoded HTTP request
   */
  private async handleRequest(
    context: HandlerContext,
    incoming: FullHttpRequest,
  ): Promise<void> {
    try {
      let request: Request
      try {
        request = this.toWebRequest(incoming)
      } catch {
        this.responseStarted = true
        this.sendErrorStatus(context, HttpResponseStatus.BAD_REQUEST)
        return
      }

      const remoteAddress = this.raw.remoteAddress ?? ''
      const pending: PendingUpgrade<T> = {
        remoteAddress,
        request: incoming,
        channel: this.channel,
        raw: this.raw,
        upgraded: false,
        accept: '',
        options: null,
      }

      this.server.registerPending(request, pending)
      let response: Response | undefined
      let fetchFailed = false
      try {
        response = await this.server.invokeFetch(request)
      } catch (error) {
        this.server.reportError(error)
        fetchFailed = true
        response = new Response(null, {
          /**
           * Internal server error status
           */
          status: 500,
        })
      } finally {
        this.server.clearPending(request)
      }

      if (!this.channel.isActive || this.raw.destroyed) {
        if (pending.upgraded && pending.options !== null) {
          this.abortUpgrade(pending.options)
        }

        return
      }

      if (fetchFailed) {
        if (pending.upgraded && pending.options !== null) {
          this.abortUpgrade(pending.options)
        }

        await this.writeHttpResponse(
          context,
          response ??
            new Response(null, {
              /**
               * Internal server error fallback status
               */
              status: 500,
            }),
        )
        void this.channel.close()
        return
      }

      if (pending.upgraded && pending.options !== null) {
        this.completeUpgrade(context, incoming, pending.accept, pending.options)
        return
      }

      await this.writeHttpResponse(
        context,
        response ??
          new Response(null, {
            /**
             * Bad request fallback status
             */
            status: 400,
          }),
      )
      void this.channel.close()
    } catch (error) {
      this.server.reportError(error)
      if (!this.responseStarted) {
        this.sendErrorStatus(context, HttpResponseStatus.INTERNAL_SERVER_ERROR)
        return
      }

      this.destroyQuietly()
    }
  }

  /**
   * Sends 101 Switching Protocols and installs frame codecs
   * @param context pipeline context
   * @param incoming original HTTP request
   * @param accept Sec-WebSocket-Accept value
   * @param upgradeOptions state and extra headers
   */
  private completeUpgrade(
    context: HandlerContext,
    incoming: FullHttpRequest,
    accept: string,
    upgradeOptions: RuntimeWebSocketUpgradeOptions<T>,
  ): void {
    let adapter: NodeWebSocketAdapter<T> | null = null
    try {
      const headers = new HttpHeaders()
      headers.set('Upgrade', 'websocket')
      headers.set('Connection', 'Upgrade')
      headers.set('Sec-WebSocket-Accept', accept)

      let hasProtocolHeader = false
      if (upgradeOptions.headers !== undefined) {
        for (const [key, value] of NodeHttpUpgradeHandler.headerEntries(
          upgradeOptions.headers,
        )) {
          if (
            !HttpHeaders.isValidName(key) ||
            !HttpHeaders.isValidValue(value)
          ) {
            throw new TypeError('Upgrade header is invalid')
          }

          const lower = key.toLowerCase()
          if (NodeHttpUpgradeHandler.reservedHeaders.has(lower)) continue
          if (lower === 'sec-websocket-protocol') hasProtocolHeader = true

          headers.add(key, value)
        }
      }

      if (!hasProtocolHeader) {
        const offered = incoming.headers.get('sec-websocket-protocol')
        const first = offered?.split(',')[0]?.trim() ?? ''
        if (first.length > 0) headers.set('Sec-WebSocket-Protocol', first)
      }

      const webSocketHandler = this.server.webSocketHandler
      const decoder = new WebSocketFrameDecoder({
        /**
         * Client frames must be masked per RFC 6455
         */
        expectMaskedFrames: true,
        /**
         * Maximum frame payload
         */
        maxFramePayloadLength: webSocketHandler.maxPayloadLength,
        /**
         * Maximum reassembled message payload
         */
        maxMessagePayloadLength: webSocketHandler.maxPayloadLength,
        /**
         * Maximum fragments per message
         */
        maxFragments: NodeHttpUpgradeHandler.maxFragments,
        /**
         * Unmask frames inside the read buffer
         */
        inPlace: true,
      })
      const encoder = new WebSocketFrameEncoder({
        /**
         * Server frames are unmasked per RFC 6455
         */
        maskPayload: false,
      })

      const switching = new FullHttpResponse(
        HttpResponseStatus.SWITCHING_PROTOCOLS,
        undefined,
        HttpVersion.HTTP_1_1,
        headers,
      )
      this.responseStarted = true
      context.writeAndFlush(switching)

      const upgrade = new WebSocketUpgrade(this.channel.pipeline)
      upgrade.install(decoder, encoder)

      adapter = new NodeWebSocketAdapter<T>(
        upgradeOptions.data,
        this.raw.remoteAddress ?? '',
        this.channel,
        this.outbound,
        this.transport,
        this.raw,
        this.server,
        webSocketHandler,
      )
      this.onUpgraded(adapter)
      this.server.addSocket(adapter)

      const frameHandler = new NodeWebSocketFrameHandler<T>(
        adapter,
        webSocketHandler,
        (error: unknown): void => {
          this.server.reportError(error)
        },
      )
      decoder.attachReceiver(
        (
          opcode: number,
          finalFragment: boolean,
          bytes: Uint8Array,
          start: number,
          length: number,
          ascii: boolean,
        ): void => {
          frameHandler.receiveFrame(
            opcode,
            finalFragment,
            bytes,
            start,
            length,
            ascii,
          )
        },
      )
      this.channel.pipeline.replace('upgrade', 'wsframe', frameHandler)
      webSocketHandler.open(adapter)
      if (adapter.readyState === 1 && this.channel.isActive) {
        upgrade.release()
      }
    } catch (error) {
      if (adapter !== null) {
        adapter.terminate()
      } else {
        this.abortUpgrade(upgradeOptions)
      }

      throw error
    }
  }

  /**
   * Notifies the WebSocket close hook for an accepted upgrade that never opened
   * @param upgradeOptions caller state from the accepted upgrade
   */
  private abortUpgrade(
    upgradeOptions: RuntimeWebSocketUpgradeOptions<T>,
  ): void {
    const adapter = new NodeWebSocketAdapter<T>(
      upgradeOptions.data,
      this.raw.remoteAddress ?? '',
      this.channel,
      this.outbound,
      this.transport,
      this.raw,
      this.server,
      this.server.webSocketHandler,
    )
    adapter.finishClose(1006, '')
  }

  /**
   * Writes a Fetch Response through the HTTP codec
   * @param context pipeline context
   * @param response reply from fetch
   */
  private async writeHttpResponse(
    context: HandlerContext,
    response: Response,
  ): Promise<void> {
    const body = new Uint8Array(await response.arrayBuffer())
    const headers = new HttpHeaders()
    response.headers.forEach((value: string, key: string): void => {
      headers.add(key, value)
    })
    headers.set('Content-Length', String(body.byteLength))
    headers.set('Connection', 'close')

    const status = HttpResponseStatus.valueOf(
      response.status,
      response.statusText || undefined,
    )
    const reply = new FullHttpResponse(
      status,
      body,
      HttpVersion.HTTP_1_1,
      headers,
    )
    this.responseStarted = true
    context.writeAndFlush(reply)
  }

  /**
   * Sends a minimal error response and closes the channel safely
   * @param context pipeline context
   * @param status HTTP error status
   */
  private sendErrorStatus(
    context: HandlerContext,
    status: HttpResponseStatus,
  ): void {
    try {
      if (this.channel.isActive) {
        const headers = new HttpHeaders()
        headers.set('Content-Length', '0')
        headers.set('Connection', 'close')
        const reply = new FullHttpResponse(
          status,
          undefined,
          HttpVersion.HTTP_1_1,
          headers,
        )
        context.writeAndFlush(reply)
      }
    } catch {
      this.destroyQuietly()
      return
    }

    try {
      void this.channel.close()
    } catch {
      this.destroyQuietly()
    }
  }

  /**
   * Destroys the underlying socket without throwing
   */
  private destroyQuietly(): void {
    try {
      this.raw.destroy()
    } catch {
      return
    }
  }

  /**
   * Validates extra handshake response headers synchronously
   * @param init extra headers input
   */
  public static validateHeaders(init: RuntimeHeadersInit): void {
    for (const [key, value] of NodeHttpUpgradeHandler.headerEntries(init)) {
      if (!HttpHeaders.isValidName(key) || !HttpHeaders.isValidValue(value)) {
        throw new TypeError('Upgrade header is invalid')
      }
    }
  }

  /**
   * Extracts name and value pairs from RuntimeHeadersInit
   * @param init extra headers input
   */
  public static headerEntries(
    init: RuntimeHeadersInit,
  ): readonly (readonly [string, string])[] {
    if (init instanceof Headers) {
      return [...init.entries()]
    }

    if (Array.isArray(init)) {
      return init as readonly (readonly [string, string])[]
    }

    return Object.entries(init as Readonly<Record<string, string>>)
  }

  /**
   * Builds a Fetch Request from a FullHttpRequest
   * @param incoming decoded HTTP request
   */
  private toWebRequest(incoming: FullHttpRequest): Request {
    const uri = incoming.uri
    if (uri.startsWith('//') || uri.startsWith('/\\') || uri.startsWith('\\')) {
      throw new TypeError('Request URI is invalid')
    }

    const rawHost = incoming.headers.getOnly('host')
    if (rawHost === undefined) {
      throw new TypeError('Host header is duplicated')
    }

    const scheme = this.secure ? 'https' : 'http'
    let host: string
    if (rawHost === null) {
      const boundHost =
        this.server.hostname.includes(':') &&
        !this.server.hostname.startsWith('[')
          ? `[${this.server.hostname}]`
          : this.server.hostname
      host = `${boundHost}:${String(this.server.port)}`
    } else {
      host = HttpHeaders.trim(rawHost)
      if (host.length === 0) throw new TypeError('Host header is empty')
    }

    const base = new URL(`${scheme}://${host}`)
    if (
      base.username !== '' ||
      base.password !== '' ||
      base.pathname !== '/' ||
      base.search !== '' ||
      base.hash !== ''
    ) {
      throw new TypeError('Host header is invalid')
    }

    const url = new URL(uri, base)
    if (uri.startsWith('/') && url.origin !== base.origin) {
      throw new TypeError('Request URI is invalid')
    }

    const headers = new Headers()
    for (const [name, value] of incoming.headers) {
      headers.append(name, value)
    }

    const method = incoming.method.name
    const hasBody =
      method !== 'GET' &&
      method !== 'HEAD' &&
      incoming.content.readableBytes > 0
    if (!hasBody) {
      return new Request(url.toString(), {
        /**
         * Request HTTP method
         */
        method,
        /**
         * Request headers
         */
        headers,
      })
    }

    const body = incoming.content.array.slice(
      incoming.content.arrayOffset + incoming.content.readerIndex,
      incoming.content.arrayOffset + incoming.content.writerIndex,
    )
    return new Request(url.toString(), {
      /**
       * Request HTTP method
       */
      method,
      /**
       * Request headers
       */
      headers,
      /**
       * Request body bytes
       */
      body,
    })
  }
}
