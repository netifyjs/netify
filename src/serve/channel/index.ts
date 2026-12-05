import type { ServerWebSocket } from 'bun'

import { ByteBuf, ByteBufPool } from '../../buffer/index.ts'
import { Channel, type ChannelOptions } from '../../channel/index.ts'
import { QueueFullError } from '../../channel/outbound/error/index.ts'
import { resolved } from '../../channel/resolved/index.ts'
import { BinaryWebSocketFrame } from '../../codec/websocket/frame/binary/index.ts'
import {
  WebSocketOutbox,
  type OutgoingMessage,
  type SendResult,
} from '../outbox/index.ts'
import { WebSocketTopics } from '../topics/index.ts'
import { WebSocketTransport, type WebSocketState } from '../transport/index.ts'

/**
 * A connection on a native Bun WebSocket server, with topics for cheap fan-out
 * @class
 */
export class WebSocketChannel extends Channel {
  /**
   * Home for frame contents, keeps nothing so released bytes aren't held
   */
  private static readonly discard: ByteBufPool = new ByteBufPool(0)

  /**
   * The native socket
   */
  private readonly socket: ServerWebSocket<WebSocketState>

  /**
   * Set while Bun is holding sends back, cleared once the outbox empties
   */
  private blocked: boolean

  /**
   * Holds sends in order while Bun is backed up
   */
  private readonly outbox: WebSocketOutbox

  /**
   * Topics this channel is on
   */
  private readonly subscribed: Set<string>

  /**
   * Looks after topics while Bun holds this socket back
   */
  private readonly topics: WebSocketTopics

  /**
   * Whether binary frames are reused
   */
  private readonly pooled: boolean

  /**
   * Frame ready for the next binary message, or null
   */
  private spare: BinaryWebSocketFrame | null

  /**
   * Settles on the native close
   */
  private readonly gone: PromiseWithResolvers<undefined>

  /**
   * Resolves after the socket closes
   */
  public readonly drained: Promise<undefined>

  /**
   * Normally built by WebSocketBootstrap
   * @param socket the native socket
   * @param options same knobs as any other channel
   * @param pooled whether binary frames are reused
   * @param closeTimeout drain time in ms
   * @param topics shared by every channel on the server
   */
  public constructor(
    socket: ServerWebSocket<WebSocketState>,
    options: ChannelOptions,
    pooled = true,
    closeTimeout: number = WebSocketOutbox.defaultCloseTimeout,
    topics: WebSocketTopics = new WebSocketTopics(),
  ) {
    const transport = new WebSocketTransport(socket)
    super(transport, options)

    this.socket = socket
    this.pooled = pooled
    this.subscribed = new Set<string>()
    this.topics = topics
    this.spare = null
    this.blocked = false
    this.gone = Promise.withResolvers<undefined>()
    this.drained = this.gone.promise
    this.outbox = new WebSocketOutbox(
      socket,
      options.maxPendingBytes ?? Channel.defaultMaxPendingBytes,
      {
        /**
         * Bun pushed back
         */
        blocked: (): void => {
          this.setBlocked(true)
        },
        /**
         * Everything waiting has gone
         */
        cleared: (): void => {
          this.setBlocked(false)
        },
      },
      closeTimeout,
    )
    transport.bind(this.outbox)
  }

  /**
   * Hands a binary message to the pipeline in a reused frame when it can
   * @param bytes the message
   */
  public handleBinary(bytes: Uint8Array): void {
    if (!this.pooled) {
      void this.handleMessage(
        new BinaryWebSocketFrame(ByteBuf.wrap(bytes)),
        bytes.length,
      )
      return
    }

    const frame =
      this.spare ??
      new BinaryWebSocketFrame(ByteBuf.forPool(WebSocketChannel.discard))
    this.spare = null
    ByteBuf.wrapInto(bytes, frame.content)

    const result = this.handleMessage(frame, bytes.length)
    if (result === resolved) {
      this.recycle(frame)
      return
    }

    void result.then(
      (): void => {
        this.recycle(frame)
      },
      (): void => {
        this.recycle(frame)
      },
    )
  }

  /**
   * Keeps the frame for the next message unless someone retained its content
   * @param frame the delivered frame
   */
  private recycle(frame: BinaryWebSocketFrame): void {
    if (frame.content.release() && !ByteBuf.debugFrames) this.spare = frame
  }

  /**
   * Whatever the upgrade hook attached, like the logged in user, or null
   */
  public get data(): unknown {
    return this.socket.data.data
  }

  /**
   * False while Bun is holding sends back for this socket
   */
  public override get isWritable(): boolean {
    return !this.blocked && super.isWritable
  }

  /**
   * Bytes the channel and Bun have taken since it opened
   */
  public override get bytesWritten(): number {
    return super.bytesWritten + this.outbox.writtenBytes
  }

  /**
   * Bytes waiting in netify for Bun to take
   */
  public override get pendingBytes(): number {
    return super.pendingBytes + this.outbox.pendingBytes
  }

  /**
   * Path and query the client asked for
   */
  public get uri(): string {
    return this.socket.data.uri
  }

  /**
   * Bytes Bun is still holding for this socket
   */
  public get bufferedAmount(): number {
    return this.socket.getBufferedAmount()
  }

  /**
   * Tells the outbox whether Bun is inside this socket's message callback
   * @param value true on the way in, false on the way out
   */
  public set receiving(value: boolean) {
    this.outbox.receiving = value
  }

  /**
   * Sends now, or queues in order if Bun is backed up, the writer calls this
   * @param message what to send
   */
  public sendNative(message: OutgoingMessage): SendResult {
    return this.outbox.send(message)
  }

  /**
   * sendNative for binary, with nothing to allocate on the way
   * @param bytes what to send
   */
  public sendBinary(bytes: Uint8Array): SendResult {
    return this.outbox.sendBinary(bytes)
  }

  /**
   * Bytes waiting on a flush
   */
  public get unflushedBytes(): number {
    return super.pendingBytes
  }

  /**
   * Sends encoded bytes as one binary message
   * @param bytes ready for the wire
   */
  public override writeEncoded(bytes: Uint8Array | ByteBuf): Promise<void> {
    const result = this.outbox.sendBinary(
      bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes,
    )
    if (result === 'full') {
      return Promise.reject(new QueueFullError())
    }

    return result === 'closed'
      ? Promise.reject(new Error('Channel is closed'))
      : resolved
  }

  /**
   * Sends encoded bytes without a promise
   * @param bytes ready for the wire
   */
  public override writeEncodedSync(bytes: Uint8Array | ByteBuf): void {
    const result = this.outbox.sendBinary(
      bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes,
    )
    if (result !== 'full') return

    void this.handleError(new Error('Write queue is full'))
  }

  /**
   * Writes and flushes encoded bytes
   * @param bytes ready for the wire
   */
  public override writeAndFlushEncoded(
    bytes: Uint8Array | ByteBuf,
  ): Promise<void> {
    return this.writeEncoded(bytes)
  }

  /**
   * Writes and flushes without a promise
   * @param bytes ready for the wire
   */
  public override writeAndFlushEncodedSync(bytes: Uint8Array | ByteBuf): void {
    this.writeEncodedSync(bytes)
  }

  /**
   * Bun has room again, so send what's waiting
   */
  public override handleDrain(): void {
    this.outbox.drain()
    super.handleDrain()
  }

  /**
   * Cleans up after the socket closes
   */
  public override handleClose(): Promise<void> {
    this.outbox.disarm()
    this.gone.resolve(undefined)
    if (this.blocked) this.unpark()

    return super.handleClose()
  }

  /**
   * Starts getting whatever is published to a topic
   * @param topic the topic
   */
  public subscribe(topic: string): boolean {
    this.subscribed.add(topic)
    if (!this.blocked) return this.socket.subscribe(topic)

    this.topics.park(topic, this)
    return true
  }

  /**
   * Stops getting a topic
   * @param topic the topic
   */
  public unsubscribe(topic: string): boolean {
    this.subscribed.delete(topic)
    if (!this.blocked) return this.socket.unsubscribe(topic)

    this.topics.unpark(topic, this)
    return true
  }

  /**
   * Whether it's subscribed to a topic
   * @param topic the topic
   */
  public isSubscribed(topic: string): boolean {
    return this.subscribed.has(topic)
  }

  /**
   * Sends to everyone else on a topic, fanned out natively
   * @param topic the topic
   * @param content bytes go as binary, strings as text
   */
  public publish(
    topic: string,
    content: ByteBuf | Uint8Array | string,
  ): number {
    const message =
      content instanceof ByteBuf ? content.toUint8Array() : content
    WebSocketOutbox.release()
    this.topics.deliver(topic, message, this)

    return this.socket.publish(topic, message)
  }

  /**
   * Moves this channel's topics off Bun
   */
  private park(): void {
    for (const topic of this.subscribed) {
      this.socket.unsubscribe(topic)
      this.topics.park(topic, this)
    }
  }

  /**
   * Hands this channel's topics back to Bun
   */
  private unpark(): void {
    const open = this.socket.readyState === 1
    for (const topic of this.subscribed) {
      this.topics.unpark(topic, this)
      if (open) this.socket.subscribe(topic)
    }
  }

  /**
   * Records the backed up state and tells the pipeline when it changes
   * @param blocked whether Bun is holding sends back
   */
  private setBlocked(blocked: boolean): void {
    if (this.blocked === blocked) return
    this.blocked = blocked
    if (blocked) this.park()
    else this.unpark()

    void this.execute((): Promise<void> =>
      this.pipeline.fireChannelWritabilityChanged(),
    )
  }
}
