import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import * as net from 'node:net'
import * as tls from 'node:tls'

import { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import { Channel } from '../../../channel/index.ts'
import type { Transport } from '../../../channel/transport/index.ts'
import { HttpObjectAggregator } from '../../../codec/http/aggregator/index.ts'
import { HttpHeaders } from '../../../codec/http/headers/index.ts'
import { FullHttpRequest } from '../../../codec/http/message/full/request/index.ts'
import { FullHttpResponse } from '../../../codec/http/message/full/response/index.ts'
import { HttpMethod } from '../../../codec/http/method/index.ts'
import { HttpServerCodec } from '../../../codec/http/server/index.ts'
import { HttpResponseStatus } from '../../../codec/http/status/index.ts'
import { HttpVersion } from '../../../codec/http/version/index.ts'
import { WebSocketFrameDecoder } from '../../../codec/websocket/decoder/index.ts'
import { WebSocketFrameEncoder } from '../../../codec/websocket/encoder/index.ts'
import { CorruptedFrameError } from '../../../codec/websocket/error/index.ts'
import { BinaryWebSocketFrame } from '../../../codec/websocket/frame/binary/index.ts'
import { CloseWebSocketFrame } from '../../../codec/websocket/frame/close/index.ts'
import { ContinuationWebSocketFrame } from '../../../codec/websocket/frame/continuation/index.ts'
import { WebSocketOpcode } from '../../../codec/websocket/frame/opcode/index.ts'
import { PingWebSocketFrame } from '../../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../../codec/websocket/frame/pong/index.ts'
import { TextWebSocketFrame } from '../../../codec/websocket/frame/text/index.ts'
import { WebSocketKey } from '../../../codec/websocket/key/index.ts'
import { WebSocketUpgrade } from '../../../codec/websocket/upgrade/index.ts'
import type {
  RuntimeHeadersInit,
  RuntimeServeWebSocketOptions,
  RuntimeTimeout,
  RuntimeTlsOptions,
  RuntimeWebSocket,
  RuntimeWebSocketHandler,
  RuntimeWebSocketServer,
  RuntimeWebSocketUpgradeOptions,
} from '../../types/index.ts'
import { NodeTlsConverter } from '../tls/index.ts'

/**
 * Bound interface and port for the listener
 */
type BoundAddress = {
  /**
   * Bound interface
   */
  hostname: string

  /**
   * Bound port number
   */
  port: number
}

/**
 * Pending HTTP upgrade state associated with a Request during fetch
 */
type PendingUpgrade<T> = {
  /**
   * Peer IP address
   */
  readonly remoteAddress: string

  /**
   * Decoded HTTP request
   */
  readonly request: FullHttpRequest

  /**
   * Underlying Netify channel for the request
   */
  readonly channel: Channel

  /**
   * Underlying Node socket for the request
   */
  readonly raw: net.Socket

  /**
   * Whether server.upgrade accepted this request
   */
  upgraded: boolean

  /**
   * Computed Sec-WebSocket-Accept header value
   */
  accept: string

  /**
   * Upgrade data and optional response headers, or null
   */
  options: RuntimeWebSocketUpgradeOptions<T> | null
}

/**
 * Adapts a Node net.Socket to Netify's Transport contract for HTTP and WebSocket channels
 * @class
 */
class NodeChannelTransport implements Transport {
  /**
   * Underlying Node socket
   */
  private readonly raw: net.Socket

  /**
   * Whether the Node stream is under write backpressure
   */
  private backpressured: boolean

  /**
   * @param raw Node TCP or TLS socket
   */
  public constructor(raw: net.Socket) {
    this.raw = raw
    this.backpressured = false
  }

  /**
   * Peer IP address
   */
  public get remoteAddress(): string {
    return this.raw.remoteAddress ?? ''
  }

  /**
   * Peer port number
   */
  public get remotePort(): number {
    return this.raw.remotePort ?? 0
  }

  /**
   * Clears backpressure after Node emits drain
   */
  public markDrained(): void {
    this.backpressured = false
  }

  /**
   * Writes bytes to the underlying Node socket
   * @param bytes payload to transmit
   */
  public write(bytes: Uint8Array): number {
    if (this.raw.destroyed || !this.raw.writable) return -1

    const length = bytes.byteLength
    if (length === 0) return 0
    if (this.backpressured) return 0

    const copy = Buffer.allocUnsafe(length)
    copy.set(bytes, 0)
    const accepted = this.raw.write(copy)
    if (!accepted) this.backpressured = true

    return length
  }

  /**
   * Writes a byte range to the underlying Node socket
   * @param bytes source array
   * @param offset starting offset
   * @param length byte count
   */
  public writeRange(bytes: Uint8Array, offset: number, length: number): number {
    if (this.raw.destroyed || !this.raw.writable) return -1
    if (length <= 0) return 0
    if (this.backpressured) return 0

    const copy = Buffer.allocUnsafe(length)
    ByteBuf.copyBytes(bytes, offset, copy, 0, length)
    const accepted = this.raw.write(copy)
    if (!accepted) this.backpressured = true

    return length
  }

  /**
   * Half-closes the socket
   */
  public end(): void {
    this.raw.end()
  }

  /**
   * Pauses inbound data flow
   */
  public pause(): boolean {
    this.raw.pause()
    return true
  }

  /**
   * Resumes inbound data flow
   */
  public resume(): void {
    this.raw.resume()
  }
}

/**
 * Server-side WebSocket implementation running on Node over a Netify Channel
 * @class
 */
class NodeWebSocketAdapter<T> implements RuntimeWebSocket<T> {
  /**
   * Shared empty payload for control frames without data
   */
  private static readonly emptyBytes: Uint8Array = new Uint8Array(0)

  /**
   * Caller-owned state attached during upgrade
   */
  public data: T

  /**
   * Peer IP address
   */
  public readonly remoteAddress: string

  /**
   * Underlying Netify channel
   */
  private readonly channel: Channel

  /**
   * Underlying Node socket
   */
  private readonly raw: net.Socket

  /**
   * Owning WebSocket server for pub-sub bookkeeping
   */
  private readonly server: NodeWebSocketServer<T>

  /**
   * Lifecycle callbacks and limits
   */
  private readonly handler: RuntimeWebSocketHandler<T>

  /**
   * Topics currently subscribed by this socket
   */
  private readonly subscribed: Set<string>

  /**
   * RFC 6455 ready state (1 open, 2 closing, 3 closed)
   */
  private state: number

  /**
   * Whether the close callback has already fired
   */
  private closeNotified: boolean

  /**
   * Close status code to report on close
   */
  private closeCode: number

  /**
   * Close reason to report on close
   */
  private closeReason: string

  /**
   * Lazy idle check timer handle, or null
   */
  private idleTimer: RuntimeTimeout | null

  /**
   * Monotonic timestamp of the latest inbound activity
   */
  private lastActivity: number

  /**
   * Whether a keep-alive ping has already gone out in this idle window
   */
  private pingSent: boolean

  /**
   * @param data caller state
   * @param remoteAddress peer IP
   * @param channel Netify channel with frame codecs installed
   * @param raw Node socket beneath the channel
   * @param server owning server
   * @param handler WebSocket protocol settings and callbacks
   */
  public constructor(
    data: T,
    remoteAddress: string,
    channel: Channel,
    raw: net.Socket,
    server: NodeWebSocketServer<T>,
    handler: RuntimeWebSocketHandler<T>,
  ) {
    this.data = data
    this.remoteAddress = remoteAddress
    this.channel = channel
    this.raw = raw
    this.server = server
    this.handler = handler
    this.subscribed = new Set<string>()
    this.state = 1
    this.closeNotified = false
    this.closeCode = 1006
    this.closeReason = ''
    this.idleTimer = null
    this.lastActivity = performance.now()
    this.pingSent = false

    if (this.handler.idleTimeout > 0) {
      const timeoutMs = this.handler.idleTimeout * 1000
      const initialDelay =
        this.handler.sendPings && timeoutMs >= 2000
          ? Math.floor(timeoutMs / 2)
          : timeoutMs
      this.scheduleIdle(initialDelay)
    }
  }

  /**
   * Current RFC 6455 ready state
   */
  public get readyState(): number {
    return this.state
  }

  /**
   * Sends a binary WebSocket message
   * @param bytes payload bytes
   */
  public sendBinary(bytes: Uint8Array): number {
    if (this.state !== 1) return 0

    const size = bytes.byteLength
    if (!this.checkBackpressure(size)) return 0

    this.channel.writeAndFlush(new BinaryWebSocketFrame(bytes))
    return this.deliveryStatus(size)
  }

  /**
   * Sends a UTF-8 text WebSocket message
   * @param text message text
   */
  public sendText(text: string): number {
    if (this.state !== 1) return 0

    const size = Buffer.byteLength(text, 'utf8')
    if (!this.checkBackpressure(size)) return 0

    this.channel.writeAndFlush(new TextWebSocketFrame(text))
    return this.deliveryStatus(size)
  }

  /**
   * Sends a pre-encoded unmasked RFC 6455 frame directly to the channel
   * @param framed immutable wire bytes
   * @param payloadBytes payload length in bytes
   */
  public sendPreframed(framed: Uint8Array, payloadBytes: number): number {
    if (this.state !== 1) return 0
    if (!this.checkBackpressure(payloadBytes)) return 0

    this.channel.sendShared(framed)
    return this.deliveryStatus(payloadBytes)
  }

  /**
   * Sends a ping control frame
   * @param bytes optional ping payload
   */
  public ping(bytes?: Uint8Array): number {
    if (this.state !== 1) return 0

    const payload = bytes ?? NodeWebSocketAdapter.emptyBytes
    this.channel.writeAndFlush(new PingWebSocketFrame(payload))
    return this.deliveryStatus(payload.byteLength)
  }

  /**
   * Sends a pong control frame
   * @param bytes optional pong payload
   */
  public pong(bytes?: Uint8Array): number {
    if (this.state !== 1) return 0

    const payload = bytes ?? NodeWebSocketAdapter.emptyBytes
    this.channel.writeAndFlush(new PongWebSocketFrame(payload))
    return this.deliveryStatus(payload.byteLength)
  }

  /**
   * Starts a graceful close handshake
   * @param code RFC 6455 close code
   * @param reason close reason text
   */
  public close(code = 1000, reason = ''): void {
    if (this.state >= 2) return

    this.state = 2
    this.closeCode = code
    this.closeReason = reason
    this.clearTimers()

    try {
      this.channel.writeAndFlush(new CloseWebSocketFrame(code, reason))
    } catch {
      this.terminate()
      return
    }

    void this.channel.close()
  }

  /**
   * Abruptly closes the underlying socket
   */
  public terminate(): void {
    if (this.state === 3) return

    this.state = 3
    this.clearTimers()
    this.raw.destroy()
    this.finishClose(this.closeCode, this.closeReason)
  }

  /**
   * Batches socket writes issued inside the callback
   * @param callback batched writes
   */
  public cork(callback: () => void): void {
    this.raw.cork()
    try {
      callback()
    } finally {
      this.raw.uncork()
    }
  }

  /**
   * Subscribes this socket to a topic
   * @param topic topic name
   */
  public subscribe(topic: string): boolean {
    if (this.state !== 1 || this.subscribed.has(topic)) return false

    this.subscribed.add(topic)
    this.server.addSubscription(topic, this)
    return true
  }

  /**
   * Unsubscribes this socket from a topic
   * @param topic topic name
   */
  public unsubscribe(topic: string): boolean {
    if (!this.subscribed.delete(topic)) return false

    this.server.removeSubscription(topic, this)
    return true
  }

  /**
   * Queued outbound bytes not yet flushed to the kernel
   */
  public getBufferedAmount(): number {
    const channelBuffered = this.channel.isReading
      ? 0
      : this.channel.pendingBytes
    const socketBuffered = this.raw.writableNeedDrain
      ? this.raw.writableLength
      : 0

    return channelBuffered + socketBuffered
  }

  /**
   * Publishes a message to every other subscriber of a topic
   * @param topic topic name
   * @param message binary or text payload
   */
  public publish(topic: string, message: Uint8Array | string): number {
    return this.server.publishExcluding(topic, message, this)
  }

  /**
   * Pauses incoming frames
   */
  public pause(): void {
    this.raw.pause()
  }

  /**
   * Resumes incoming frames
   */
  public resume(): void {
    this.raw.resume()
  }

  /**
   * Marks recent inbound traffic for the lazy idle timer
   */
  public resetIdle(): void {
    this.lastActivity = performance.now()
    this.pingSent = false
  }

  /**
   * Records a remote close frame and completes the handshake
   * @param code peer close code, or null
   * @param reason peer close reason
   */
  public handleRemoteClose(code: number | null, reason: string): void {
    this.closeCode = code ?? 1005
    this.closeReason = reason
    if (this.state === 1) {
      this.state = 2
      this.clearTimers()
      try {
        this.channel.writeAndFlush(new CloseWebSocketFrame(code, reason))
      } catch {
        this.terminate()
        return
      }

      void this.channel.close()
      return
    }

    if (this.state === 2) {
      void this.channel.close()
    }
  }

  /**
   * Notifies the drain callback after write pressure clears
   */
  public notifyDrain(): void {
    if (this.state === 1) this.handler.drain?.(this)
  }

  /**
   * Cleans up subscriptions, timers and fires close once
   * @param code close status code
   * @param reason close reason text
   */
  public finishClose(code?: number, reason?: string): void {
    if (this.closeNotified) return

    this.closeNotified = true
    this.state = 3
    this.clearTimers()

    for (const topic of this.subscribed) {
      this.server.removeSubscription(topic, this)
    }

    this.subscribed.clear()
    this.server.removeSocket(this)
    this.handler.close(this, code ?? this.closeCode, reason ?? this.closeReason)
  }

  /**
   * Enforces backpressureLimit and closeOnBackpressureLimit
   * @param incomingBytes byte count about to be queued
   */
  private checkBackpressure(incomingBytes: number): boolean {
    const limit = this.handler.backpressureLimit
    if (limit <= 0) return true

    const buffered =
      this.channel.pendingBytes +
      (this.raw.writableNeedDrain ? this.raw.writableLength : 0)
    if (buffered + incomingBytes <= limit) return true

    if (this.handler.closeOnBackpressureLimit) {
      this.closeCode = 1008
      this.closeReason = ''
      this.terminate()
      return false
    }

    return true
  }

  /**
   * Reports Bun-compatible send status after queuing a frame
   * @param payloadBytes payload length
   */
  private deliveryStatus(payloadBytes: number): number {
    if (!this.channel.isWritable || this.raw.writableNeedDrain) return -1

    return payloadBytes > 0 ? payloadBytes : 1
  }

  /**
   * Arms a single unref'd timer for the next idle check
   * @param delayMs milliseconds before the next check
   */
  private scheduleIdle(delayMs: number): void {
    const timer = setTimeout((): void => {
      this.onIdleCheck()
    }, delayMs)
    timer.unref()
    this.idleTimer = timer
  }

  /**
   * Checks inactivity thresholds and sends a ping or closes the socket
   */
  private onIdleCheck(): void {
    this.idleTimer = null
    if (this.state !== 1 || this.handler.idleTimeout <= 0) return

    const timeoutMs = this.handler.idleTimeout * 1000
    const elapsed = performance.now() - this.lastActivity
    if (elapsed >= timeoutMs) {
      this.closeCode = 1001
      this.closeReason = ''
      this.terminate()
      return
    }

    if (this.handler.sendPings && timeoutMs >= 2000) {
      const pingAt = Math.floor(timeoutMs / 2)
      if (!this.pingSent && elapsed >= pingAt) {
        this.pingSent = true
        this.ping()
        if (this.readyState !== 1) return
      }

      const nextTarget = this.pingSent ? timeoutMs : pingAt
      this.scheduleIdle(Math.max(1, Math.ceil(nextTarget - elapsed)))
      return
    }

    this.scheduleIdle(Math.max(1, Math.ceil(timeoutMs - elapsed)))
  }

  /**
   * Clears the active idle timer
   */
  private clearTimers(): void {
    if (this.idleTimer !== null) {
      clearTimeout(this.idleTimer)
      this.idleTimer = null
    }
  }
}

/**
 * Pipeline handler delivering decoded WebSocket frames to a NodeWebSocketAdapter
 * @class
 */
class NodeWebSocketFrameHandler<T> extends InboundHandlerAdapter {
  /**
   * Active WebSocket adapter
   */
  private readonly socket: NodeWebSocketAdapter<T>

  /**
   * Caller lifecycle callbacks
   */
  private readonly handler: RuntimeWebSocketHandler<T>

  /**
   * Fragmented message kind currently being reassembled, or null
   */
  private fragmentKind: 'text' | 'binary' | null

  /**
   * Collected chunks of an in-flight fragmented message
   */
  private fragmentChunks: Uint8Array[]

  /**
   * Total byte length collected across fragments
   */
  private fragmentBytes: number

  /**
   * Strict UTF-8 decoder for fragmented text messages
   */
  private readonly textDecoder: TextDecoder

  /**
   * @param socket WebSocket adapter receiving events
   * @param handler caller lifecycle callbacks and limits
   */
  public constructor(
    socket: NodeWebSocketAdapter<T>,
    handler: RuntimeWebSocketHandler<T>,
  ) {
    super()

    this.socket = socket
    this.handler = handler
    this.fragmentKind = null
    this.fragmentChunks = []
    this.fragmentBytes = 0
    this.textDecoder = new TextDecoder('utf-8', {
      /**
       * Reject invalid UTF-8 sequences
       */
      fatal: true,
    })
  }

  /**
   * Forwards writability recovery to the WebSocket drain hook
   * @param context handler context
   */
  public override channelWritabilityChanged(context: HandlerContext): void {
    if (context.channel.isWritable) this.socket.notifyDrain()
  }

  /**
   * Dispatches decoded WebSocket frames
   * @param _context handler context
   * @param message decoded frame
   */
  public override channelRead(
    _context: HandlerContext,
    message: unknown,
  ): void {
    this.socket.resetIdle()

    if (message instanceof PingWebSocketFrame) {
      const payload = NodeWebSocketFrameHandler.bytesOf(message.content)
      this.socket.pong(payload)
      this.handler.ping?.(this.socket, payload)
      return
    }

    if (message instanceof PongWebSocketFrame) {
      const payload = NodeWebSocketFrameHandler.bytesOf(message.content)
      this.handler.pong?.(this.socket, payload)
      return
    }

    if (message instanceof CloseWebSocketFrame) {
      this.socket.handleRemoteClose(message.statusCode, message.reasonText)
      return
    }

    if (message instanceof TextWebSocketFrame) {
      if (message.finalFragment) {
        this.handler.message(this.socket, message.text())
        return
      }

      this.beginFragment(
        'text',
        NodeWebSocketFrameHandler.bytesOf(message.content),
      )
      return
    }

    if (message instanceof BinaryWebSocketFrame) {
      const payload = NodeWebSocketFrameHandler.bytesOf(message.content)
      if (message.finalFragment) {
        this.handler.message(this.socket, payload)
        return
      }

      this.beginFragment('binary', payload)
      return
    }

    if (message instanceof ContinuationWebSocketFrame) {
      this.appendFragment(
        NodeWebSocketFrameHandler.bytesOf(message.content),
        message.finalFragment,
      )
    }
  }

  /**
   * Closes the WebSocket with the protocol close status on decoder errors
   * @param _context handler context
   * @param error decoder or pipeline error
   */
  public override exceptionCaught(
    _context: HandlerContext,
    error: unknown,
  ): void {
    const status = error instanceof CorruptedFrameError ? error.status : 1002
    this.socket.close(status, '')
  }

  /**
   * Finishes closing after the channel goes inactive
   */
  public override channelInactive(): void {
    this.socket.finishClose()
  }

  /**
   * Starts reassembling a fragmented message
   * @param kind text or binary
   * @param first initial fragment bytes
   */
  private beginFragment(kind: 'text' | 'binary', first: Uint8Array): void {
    if (first.byteLength > this.handler.maxPayloadLength) {
      this.socket.close(1009, '')
      return
    }

    this.fragmentKind = kind
    this.fragmentChunks = [first]
    this.fragmentBytes = first.byteLength
  }

  /**
   * Appends a continuation fragment and delivers the complete message on FIN
   * @param chunk continuation bytes
   * @param isFinal whether this fragment ends the message
   */
  private appendFragment(chunk: Uint8Array, isFinal: boolean): void {
    if (this.fragmentKind === null) {
      this.socket.close(1002, '')
      return
    }

    const total = this.fragmentBytes + chunk.byteLength
    if (total > this.handler.maxPayloadLength) {
      this.fragmentKind = null
      this.fragmentChunks = []
      this.fragmentBytes = 0
      this.socket.close(1009, '')
      return
    }

    this.fragmentChunks.push(chunk)
    this.fragmentBytes = total
    if (!isFinal) return

    const joined = new Uint8Array(total)
    let offset = 0
    for (const part of this.fragmentChunks) {
      joined.set(part, offset)
      offset += part.byteLength
    }

    const kind = this.fragmentKind
    this.fragmentKind = null
    this.fragmentChunks = []
    this.fragmentBytes = 0

    if (kind === 'binary') {
      this.handler.message(this.socket, joined)
      return
    }

    let decoded: string
    try {
      decoded = this.textDecoder.decode(joined)
    } catch {
      this.socket.close(1007, '')
      return
    }

    this.handler.message(this.socket, decoded)
  }

  /**
   * Extracts an owned Uint8Array from a frame ByteBuf
   * @param content frame payload buffer
   */
  private static bytesOf(content: ByteBuf): Uint8Array {
    const start = content.arrayOffset + content.readerIndex
    const end = content.arrayOffset + content.writerIndex
    if (start === 0 && end === content.array.length) {
      return content.array
    }

    return content.array.slice(start, end)
  }
}

/**
 * Pipeline handler bridging decoded HTTP requests to fetch and WebSocket upgrade
 * @class
 */
class NodeHttpUpgradeHandler<T> extends InboundHandlerAdapter {
  /**
   * Handshake response headers controlled exclusively by the server
   */
  private static readonly reservedHeaders: ReadonlySet<string> =
    new Set<string>(['upgrade', 'connection', 'sec-websocket-accept'])

  /**
   * Owning WebSocket server
   */
  private readonly server: NodeWebSocketServer<T>

  /**
   * Underlying Netify channel
   */
  private readonly channel: Channel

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
   * @param raw Node socket
   * @param secure true if TLS is active
   * @param onUpgraded registers the upgraded WebSocket adapter
   */
  public constructor(
    server: NodeWebSocketServer<T>,
    channel: Channel,
    raw: net.Socket,
    secure: boolean,
    onUpgraded: (socket: NodeWebSocketAdapter<T>) => void,
  ) {
    super()

    this.server = server
    this.channel = channel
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
      try {
        response = await this.server.invokeFetch(request)
      } catch {
        response = new Response(null, { status: 500 })
      } finally {
        this.server.clearPending(request)
      }

      if (!this.channel.isActive) return

      if (pending.upgraded && pending.options !== null) {
        this.completeUpgrade(context, incoming, pending.accept, pending.options)
        return
      }

      await this.writeHttpResponse(
        context,
        response ?? new Response(null, { status: 400 }),
      )
      void this.channel.close()
    } catch {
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
    const headers = new HttpHeaders()
    headers.set('Upgrade', 'websocket')
    headers.set('Connection', 'Upgrade')
    headers.set('Sec-WebSocket-Accept', accept)

    let hasProtocolHeader = false
    if (upgradeOptions.headers !== undefined) {
      for (const [key, value] of NodeHttpUpgradeHandler.headerEntries(
        upgradeOptions.headers,
      )) {
        if (!HttpHeaders.isValidName(key) || !HttpHeaders.isValidValue(value)) {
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
       * Owned copies avoid aliasing read buffers
       */
      inPlace: false,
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

    this.raw.setTimeout(0)

    const upgrade = new WebSocketUpgrade(this.channel.pipeline)
    upgrade.install(decoder, encoder)

    const adapter = new NodeWebSocketAdapter<T>(
      upgradeOptions.data,
      this.raw.remoteAddress ?? '',
      this.channel,
      this.raw,
      this.server,
      webSocketHandler,
    )
    this.onUpgraded(adapter)
    this.server.addSocket(adapter)

    this.channel.pipeline.replace(
      'upgrade',
      'wsframe',
      new NodeWebSocketFrameHandler<T>(adapter, webSocketHandler),
    )
    upgrade.release()
    webSocketHandler.open(adapter)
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
   * Extracts name and value pairs from RuntimeHeadersInit
   * @param init extra headers input
   */
  private static headerEntries(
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

/**
 * Node WebSocket server on Netify HTTP and frame codecs
 * @class
 */
export class NodeWebSocketServer<T> implements RuntimeWebSocketServer<T> {
  /**
   * Milliseconds allowed for an HTTP request before upgrade completes
   */
  private static readonly preUpgradeTimeoutMs: number = 10_000

  /**
   * Shared encoder for string socket chunks
   */
  private static readonly textEncoder: TextEncoder = new TextEncoder()

  /**
   * Optional in-place TLS reloader for wss servers
   */
  public readonly reloadTls: ((tls: RuntimeTlsOptions) => void) | undefined

  /**
   * WebSocket lifecycle callbacks and limits
   */
  public readonly webSocketHandler: RuntimeWebSocketHandler<T>

  /**
   * Underlying Node TCP or TLS server
   */
  private readonly server: net.Server

  /**
   * Bound interface and port holder
   */
  private readonly bound: BoundAddress

  /**
   * Caller HTTP upgrade gate
   */
  private readonly fetchHandler: RuntimeServeWebSocketOptions<T>['fetch']

  /**
   * Pending requests inside fetch
   */
  private readonly pending: Map<Request, PendingUpgrade<T>>

  /**
   * Topic name to subscribed WebSocket adapters
   */
  private readonly topics: Map<string, Set<NodeWebSocketAdapter<T>>>

  /**
   * Active raw Node sockets for forced shutdown
   */
  private readonly rawSockets: Set<net.Socket>

  /**
   * Active upgraded WebSocket adapters
   */
  private readonly sockets: Set<NodeWebSocketAdapter<T>>

  /**
   * @param server Node net or tls server
   * @param bound bound host and port holder
   * @param options server options
   * @param rawSockets tracked open TCP sockets
   * @param reloadTls optional TLS reloader
   */
  private constructor(
    server: net.Server,
    bound: BoundAddress,
    options: RuntimeServeWebSocketOptions<T>,
    rawSockets: Set<net.Socket>,
    reloadTls: ((tls: RuntimeTlsOptions) => void) | undefined,
  ) {
    this.server = server
    this.bound = bound
    this.fetchHandler = options.fetch
    this.webSocketHandler = options.websocket
    this.pending = new Map<Request, PendingUpgrade<T>>()
    this.topics = new Map<string, Set<NodeWebSocketAdapter<T>>>()
    this.rawSockets = rawSockets
    this.sockets = new Set<NodeWebSocketAdapter<T>>()
    this.reloadTls = reloadTls
  }

  /**
   * Bound interface
   */
  public get hostname(): string {
    return this.bound.hostname
  }

  /**
   * Bound port number
   */
  public get port(): number {
    return this.bound.port
  }

  /**
   * Starts a Node HTTP and WebSocket server
   * @param options bind settings, fetch gate and callbacks
   */
  public static async start<T>(
    options: RuntimeServeWebSocketOptions<T>,
  ): Promise<RuntimeWebSocketServer<T>> {
    const rawSockets = new Set<net.Socket>()
    const bound: BoundAddress = {
      hostname: options.hostname ?? '0.0.0.0',
      port: options.port,
    }

    let server: net.Server
    let tlsServer: tls.Server | null = null
    let reloadTls: ((nextTls: RuntimeTlsOptions) => void) | undefined =
      undefined

    if (options.tls !== undefined) {
      const converted = await NodeTlsConverter.from(
        options.tls,
      ).toServerOptions()
      tlsServer = tls.createServer(converted)
      server = tlsServer
      reloadTls = (nextTls: RuntimeTlsOptions): void => {
        tlsServer?.setSecureContext(
          NodeTlsConverter.from(nextTls).toSecureContextSync(),
        )
      }
    } else {
      server = net.createServer({
        /**
         * Full close behaviour
         */
        allowHalfOpen: false,
      })
    }

    const instance = new NodeWebSocketServer<T>(
      server,
      bound,
      options,
      rawSockets,
      reloadTls,
    )

    const trackRaw = (raw: net.Socket): void => {
      rawSockets.add(raw)
      raw.once('close', (): void => {
        rawSockets.delete(raw)
      })
    }

    if (tlsServer !== null) {
      tlsServer.on('connection', (raw: net.Socket): void => {
        trackRaw(raw)
      })
      tlsServer.on('secureConnection', (raw: tls.TLSSocket): void => {
        trackRaw(raw)
        instance.attachConnection(raw, true)
      })
    } else {
      server.on('connection', (raw: net.Socket): void => {
        trackRaw(raw)
        instance.attachConnection(raw, false)
      })
    }

    await NodeWebSocketServer.listenServer(server, options, bound)
    return instance
  }

  /**
   * Stops accepting requests
   * @param closeActiveConnections drop open sockets as well
   */
  public stop(closeActiveConnections?: boolean): void {
    this.server.close()
    if (closeActiveConnections !== true) return

    for (const socket of [...this.sockets]) {
      socket.terminate()
    }

    for (const raw of [...this.rawSockets]) {
      raw.destroy()
    }
  }

  /**
   * Publishes a message to a topic
   * @param topic topic name
   * @param message binary or text payload
   */
  public publish(topic: string, message: Uint8Array | string): number {
    return this.publishExcluding(topic, message, null)
  }

  /**
   * Counts sockets currently subscribed to a topic
   * @param topic topic name
   */
  public subscriberCount(topic: string): number {
    return this.topics.get(topic)?.size ?? 0
  }

  /**
   * Peer IP for an active fetch request, or null
   * @param request incoming request
   */
  public requestIP(request: Request): { readonly address: string } | null {
    const entry = this.pending.get(request)
    if (entry === undefined) return null

    return { address: entry.remoteAddress }
  }

  /**
   * Accepts a valid WebSocket upgrade request
   * @param request incoming request
   * @param options state and extra headers
   */
  public upgrade(
    request: Request,
    options: RuntimeWebSocketUpgradeOptions<T>,
  ): boolean {
    const entry = this.pending.get(request)
    if (
      entry === undefined ||
      entry.upgraded ||
      !entry.channel.isActive ||
      entry.raw.destroyed
    ) {
      return false
    }

    const incoming = entry.request
    const rawKey = incoming.headers.getOnly('sec-websocket-key')
    const key =
      typeof rawKey === 'string'
        ? new WebSocketKey(HttpHeaders.trim(rawKey))
        : null
    if (NodeWebSocketServer.refusal(incoming, key) !== null || key === null) {
      return false
    }

    entry.accept = createHash('sha1')
      .update(`${key.value}${WebSocketKey.GUID}`)
      .digest('base64')
    entry.upgraded = true
    entry.options = options
    return true
  }

  /**
   * Tracks an in-flight request for upgrade and IP lookup
   * @param request Fetch Request
   * @param pending upgrade state
   */
  public registerPending(request: Request, pending: PendingUpgrade<T>): void {
    this.pending.set(request, pending)
  }

  /**
   * Clears an in-flight request after fetch settles
   * @param request Fetch Request
   */
  public clearPending(request: Request): void {
    this.pending.delete(request)
  }

  /**
   * Invokes the user-supplied fetch handler
   * @param request Fetch Request
   */
  public invokeFetch(
    request: Request,
  ): Response | undefined | Promise<Response | undefined> {
    return this.fetchHandler(request, this)
  }

  /**
   * Tracks an upgraded WebSocket adapter
   * @param socket active WebSocket
   */
  public addSocket(socket: NodeWebSocketAdapter<T>): void {
    this.sockets.add(socket)
  }

  /**
   * Untracks a closed WebSocket adapter
   * @param socket closed WebSocket
   */
  public removeSocket(socket: NodeWebSocketAdapter<T>): void {
    this.sockets.delete(socket)
  }

  /**
   * Adds a subscriber to a topic
   * @param topic topic name
   * @param socket subscriber
   */
  public addSubscription(topic: string, socket: NodeWebSocketAdapter<T>): void {
    let members = this.topics.get(topic)
    if (members === undefined) {
      members = new Set<NodeWebSocketAdapter<T>>()
      this.topics.set(topic, members)
    }

    members.add(socket)
  }

  /**
   * Removes a subscriber from a topic
   * @param topic topic name
   * @param socket subscriber
   */
  public removeSubscription(
    topic: string,
    socket: NodeWebSocketAdapter<T>,
  ): void {
    const members = this.topics.get(topic)
    if (members === undefined) return

    members.delete(socket)
    if (members.size === 0) this.topics.delete(topic)
  }

  /**
   * Publishes to topic subscribers, skipping one socket if set
   * @param topic topic name
   * @param message binary or text payload
   * @param excluded socket to skip, or null
   */
  public publishExcluding(
    topic: string,
    message: Uint8Array | string,
    excluded: NodeWebSocketAdapter<T> | null,
  ): number {
    const members = this.topics.get(topic)
    if (members === undefined || members.size === 0) return 0
    if (members.size === 1 && excluded !== null && members.has(excluded)) {
      return 0
    }

    const payloadBytes =
      typeof message === 'string'
        ? Buffer.byteLength(message, 'utf8')
        : message.byteLength
    const framed = NodeWebSocketServer.encodePublishFrame(message, payloadBytes)

    let delivered = 0
    let backpressured = false
    for (const member of members) {
      if (member === excluded) continue

      const result = member.sendPreframed(framed, payloadBytes)
      if (result < 0) {
        backpressured = true
      } else if (result > 0) {
        delivered += payloadBytes
      }
    }

    return backpressured ? -1 : delivered
  }

  /**
   * Wires an HTTP pipeline onto an accepted Node socket
   * @param raw Node socket
   * @param secure whether TLS is active
   */
  private attachConnection(raw: net.Socket, secure: boolean): void {
    raw.setNoDelay(true)

    const onPreUpgradeTimeout = (): void => {
      raw.destroy()
    }
    raw.setTimeout(NodeWebSocketServer.preUpgradeTimeoutMs)
    raw.once('timeout', onPreUpgradeTimeout)

    const transport = new NodeChannelTransport(raw)
    const channel = new Channel(transport)
    let upgradedSocket: NodeWebSocketAdapter<T> | null = null

    channel.activate((): void => {
      channel.pipeline.addLast<HttpServerCodec>('http', new HttpServerCodec())
      channel.pipeline.addLast<HttpObjectAggregator>(
        'aggregator',
        new HttpObjectAggregator(64 * 1024),
      )
      channel.pipeline.addLast<NodeHttpUpgradeHandler<T>>(
        'upgrade',
        new NodeHttpUpgradeHandler<T>(
          this,
          channel,
          raw,
          secure,
          (socket: NodeWebSocketAdapter<T>): void => {
            raw.removeListener('timeout', onPreUpgradeTimeout)
            upgradedSocket = socket
          },
        ),
      )
    })

    raw.on('data', (chunk: Buffer | string): void => {
      const bytes: Uint8Array =
        typeof chunk === 'string'
          ? NodeWebSocketServer.textEncoder.encode(chunk)
          : chunk
      channel.receiveBytes(bytes)
    })

    raw.on('drain', (): void => {
      transport.markDrained()
      channel.drained()
    })

    raw.on('error', (error: Error): void => {
      channel.failed(error)
    })

    raw.once('close', (): void => {
      channel.ended()
      upgradedSocket?.finishClose()
    })
  }

  /**
   * Validates RFC 6455 upgrade requirements and returns a refusal reason, or null
   * @param incoming decoded HTTP request
   * @param key parsed Sec-WebSocket-Key, or null
   */
  private static refusal(
    incoming: FullHttpRequest,
    key: WebSocketKey | null,
  ): string | null {
    if (incoming.method !== HttpMethod.GET) return 'Method is not allowed'
    if (!incoming.version.keepAliveDefault) return 'Version is unsupported'
    if (incoming.content.readableBytes !== 0) {
      return 'Upgrade body is not allowed'
    }

    const host = incoming.headers.getOnly('host')
    if (typeof host !== 'string' || HttpHeaders.trim(host) === '') {
      return 'Host header is invalid'
    }

    if (!incoming.headers.hasToken('upgrade', 'websocket')) {
      return 'Upgrade header is invalid'
    }

    if (!incoming.headers.hasToken('connection', 'upgrade')) {
      return 'Connection header is invalid'
    }

    const version = incoming.headers.getOnly('sec-websocket-version')
    if (typeof version !== 'string' || HttpHeaders.trim(version) !== '13') {
      return 'Version header is invalid'
    }

    if (key?.isValid !== true) return 'Key is invalid'

    return null
  }

  /**
   * Encodes a text or binary publish payload into one unmasked RFC 6455 frame
   * @param message text or binary payload
   * @param payloadBytes precomputed payload byte length
   */
  private static encodePublishFrame(
    message: Uint8Array | string,
    payloadBytes: number,
  ): Uint8Array {
    const opcode =
      typeof message === 'string'
        ? WebSocketOpcode.TEXT
        : WebSocketOpcode.BINARY
    const extended = payloadBytes < 126 ? 0 : payloadBytes <= 0xffff ? 2 : 8
    const headerLength = 2 + extended
    const frame = new Uint8Array(headerLength + payloadBytes)

    frame[0] = 0x80 | opcode
    if (extended === 0) {
      frame[1] = payloadBytes
    } else if (extended === 2) {
      frame[1] = 126
      frame[2] = payloadBytes >>> 8
      frame[3] = payloadBytes & 0xff
    } else {
      frame[1] = 127
      const high = Math.floor(payloadBytes / 0x100000000)
      const low = payloadBytes >>> 0
      frame[2] = (high >>> 24) & 0xff
      frame[3] = (high >>> 16) & 0xff
      frame[4] = (high >>> 8) & 0xff
      frame[5] = high & 0xff
      frame[6] = (low >>> 24) & 0xff
      frame[7] = (low >>> 16) & 0xff
      frame[8] = (low >>> 8) & 0xff
      frame[9] = low & 0xff
    }

    if (typeof message === 'string') {
      ByteBuf.writeUtf8(message, frame, headerLength, payloadBytes)
    } else {
      frame.set(message, headerLength)
    }

    return frame
  }

  /**
   * Binds the server and populates the bound address holder
   * @param server created server
   * @param options bind options
   * @param bound mutable host and port holder
   */
  private static listenServer<T>(
    server: net.Server,
    options: RuntimeServeWebSocketOptions<T>,
    bound: BoundAddress,
  ): Promise<void> {
    return new Promise<void>(
      (resolve: () => void, reject: (error: Error) => void): void => {
        const onListenError = (error: Error): void => {
          reject(error)
        }
        server.once('error', onListenError)

        const host = options.hostname ?? '0.0.0.0'
        const listenOptions: net.ListenOptions = {
          /**
           * Interface to bind
           */
          host,
          /**
           * Port to bind
           */
          port: options.port,
          ...(options.reusePort === true ? { reusePort: true } : {}),
        }

        server.listen(listenOptions, (): void => {
          server.removeListener('error', onListenError)
          server.on('error', (): void => undefined)

          const address = server.address()
          bound.hostname =
            typeof address === 'string' ? address : (address?.address ?? host)
          bound.port =
            typeof address === 'string' ? 0 : (address?.port ?? options.port)
          resolve()
        })
      },
    )
  }
}
