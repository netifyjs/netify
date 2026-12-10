import type { ServerWebSocket } from 'bun'

import { ByteBuf, ByteBufPool } from '../../buffer/index.ts'
import { Channel, type ChannelOptions } from '../../channel/index.ts'
import { BinaryWebSocketFrame } from '../../codec/websocket/frame/binary/index.ts'
import { TextWebSocketFrame } from '../../codec/websocket/frame/text/index.ts'
import { WebSocketOutbound } from '../outbound/index.ts'
import type { TopicPublisher, WebSocketTopics } from '../topics/index.ts'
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
   * Where messages wait for Bun
   */
  private readonly sender: WebSocketOutbound

  /**
   * Topic bookkeeping shared across the server
   */
  private readonly topics: WebSocketTopics

  /**
   * Whether binary frames are reused
   */
  private readonly pooled: boolean

  /**
   * Server generation owning this socket, or null
   */
  private readonly owner: TopicPublisher | null

  /**
   * Frame ready for the next binary message, or null
   */
  private spare: BinaryWebSocketFrame | null

  /**
   * Frame ready for the next text message, or null
   */
  private spareText: TextWebSocketFrame | null

  /**
   * Normally built by WebSocketBootstrap
   * @param socket the native socket
   * @param options same knobs as any other channel
   * @param topics shared by every channel on the server
   * @param pooled whether binary frames are reused
   * @param owner server generation owning this socket, or null
   */
  public constructor(
    socket: ServerWebSocket<WebSocketState>,
    options: ChannelOptions,
    topics: WebSocketTopics,
    pooled = true,
    owner: TopicPublisher | null = null,
  ) {
    const transport = new WebSocketTransport(socket, topics)
    super(transport, { ...options, outbound: WebSocketOutbound.of })

    const outbound = transport.outbound
    if (outbound === null) throw new Error('Outbound is missing')

    this.socket = socket
    this.sender = outbound
    this.topics = topics
    this.pooled = pooled
    this.owner = owner
    this.spare = null
    this.spareText = null
  }

  /**
   * Whatever the upgrade hook attached, like the logged in user, or null
   */
  public get data(): unknown {
    return this.socket.data.data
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
    return this.sender.bufferedAmount
  }

  /**
   * Hands a text message to the pipeline, in a reused frame if it can
   * @param text the message
   */
  public receiveText(text: string): void {
    const size = Buffer.byteLength(text, 'utf8')
    this.sender.noteTextSize(text, size)
    try {
      if (!this.pooled || this.isReadPaused || this.isReading) {
        const frame = new TextWebSocketFrame(text)
        TextWebSocketFrame.wrapInto(text, size, frame)
        this.receive(frame, size)
        return
      }

      const frame = this.spareText ?? new TextWebSocketFrame('')
      this.spareText = null
      TextWebSocketFrame.wrapInto(text, size, frame)

      this.receive(frame, size)
      if (!frame.hasContent) {
        if (!this.hasPaused() && !ByteBuf.debugFrames) {
          TextWebSocketFrame.wrapInto('', -1, frame)
          this.spareText = frame
        }
      } else {
        frame.content.release()
      }
    } finally {
      this.sender.clearTextSize()
    }
  }

  /**
   * Hands a binary message to the pipeline, in a reused frame if it can
   * @param bytes the message
   */
  public receiveBinary(bytes: Uint8Array): void {
    if (!this.pooled || this.isReadPaused || this.isReading) {
      this.receive(new BinaryWebSocketFrame(ByteBuf.wrap(bytes)), bytes.length)
      return
    }

    const frame =
      this.spare ??
      new BinaryWebSocketFrame(ByteBuf.forPool(WebSocketChannel.discard))
    this.spare = null
    ByteBuf.wrapInto(bytes, frame.content)

    this.receive(frame, bytes.length)
    if (!this.hasPaused() && frame.content.release() && !ByteBuf.debugFrames) {
      frame.content.clearBacking()
      this.spare = frame
    }
  }

  /**
   * Starts getting whatever is published to a topic
   * @param topic the topic
   */
  public subscribe(topic: string): boolean {
    return this.sender.subscribe(topic)
  }

  /**
   * Stops getting a topic
   * @param topic the topic
   */
  public unsubscribe(topic: string): boolean {
    return this.sender.unsubscribe(topic)
  }

  /**
   * Whether it's subscribed to a topic
   * @param topic the topic
   */
  public isSubscribed(topic: string): boolean {
    return this.sender.isSubscribed(topic)
  }

  /**
   * Sends to everyone else on a topic, encoded once and fanned out natively
   * @param topic the topic
   * @param content bytes go as binary, strings as text
   */
  public publish(
    topic: string,
    content: ByteBuf | Uint8Array | string,
  ): number {
    const message =
      content instanceof ByteBuf ? content.toUint8Array() : content

    return this.topics.publish(
      this.socket,
      topic,
      message,
      this.sender,
      this.owner,
    )
  }
}
