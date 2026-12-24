import { ByteBuf, ByteBufPool } from '../../buffer/index.ts'
import { Channel, type ChannelOptions } from '../../channel/index.ts'
import { BinaryWebSocketFrame } from '../../codec/websocket/frame/binary/index.ts'
import { TextWebSocketFrame } from '../../codec/websocket/frame/text/index.ts'
import type { RuntimeWebSocket } from '../../runtime/types/index.ts'
import { WebSocketOutbound } from '../outbound/index.ts'
import { SocketProbe } from '../probe/index.ts'
import type { TopicPublisher, WebSocketTopics } from '../topics/index.ts'
import { WebSocketTransport, type WebSocketState } from '../transport/index.ts'

/**
 * A connection on a WebSocket server, with topics for cheap fan-out
 * @class
 */
export class WebSocketChannel extends Channel {
  /**
   * Home for frame contents, keeps nothing so released bytes aren't held
   */
  private static readonly discard: ByteBufPool = new ByteBufPool(0)

  /**
   * Underlying runtime WebSocket
   */
  private readonly socket: RuntimeWebSocket<WebSocketState>

  /**
   * Outbound message queue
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
   * @param socket underlying runtime WebSocket
   * @param options same knobs as any other channel
   * @param topics shared by every channel on the server
   * @param pooled whether binary frames are reused
   * @param owner server generation owning this socket, or null
   */
  public constructor(
    socket: RuntimeWebSocket<WebSocketState>,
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
   * Outbound bytes still held by the runtime for this socket
   */
  public get bufferedAmount(): number {
    return this.sender.bufferedAmount
  }

  /**
   * Whether this channel belongs to a given server generation
   * @param server candidate owning server
   */
  public belongsTo(server: TopicPublisher): boolean {
    return this.owner === server
  }

  /**
   * Hands a text message to the pipeline, in a reused frame if it can
   * @param text the message
   * @param byteLength optional precomputed UTF-8 byte length
   */
  public receiveText(text: string, byteLength?: number): void {
    const size = byteLength ?? Buffer.byteLength(text, 'utf8')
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

    const frame = this.takeFrame()
    ByteBuf.wrapInto(bytes, frame.content)
    this.receivePooled(frame, bytes.length)
  }

  /**
   * Hands over a binary message that's part of a bigger buffer
   * @param batch positioned at the message
   * @param size how long it is
   */
  public receiveSlice(batch: ByteBuf, size: number): void {
    if (!this.pooled || this.isReadPaused || this.isReading) {
      const content = batch.slice(batch.readerIndex, size)
      this.receive(new BinaryWebSocketFrame(content), size)
      return
    }

    const frame = this.takeFrame()
    batch.sliceInto(batch.readerIndex, size, frame.content)
    this.receivePooled(frame, size)
  }

  /**
   * Takes the reused frame, or a new one while it's out
   */
  private takeFrame(): BinaryWebSocketFrame {
    const frame =
      this.spare ??
      new BinaryWebSocketFrame(ByteBuf.forPool(WebSocketChannel.discard))

    this.spare = null
    return frame
  }

  /**
   * Hands a reused frame to the pipeline and takes it back if nobody kept it
   * @param frame the frame
   * @param size bytes it counts for
   */
  private receivePooled(frame: BinaryWebSocketFrame, size: number): void {
    this.receive(frame, size)
    if (!this.hasPaused() && frame.content.release() && !ByteBuf.debugFrames) {
      frame.content.clearBacking()
      this.spare = frame
    }
  }

  /**
   * Looks at it up close
   * @param namer what to call it, or null
   * @param isNew whether it connected since the last look
   */
  public probe(
    namer: ((channel: Channel) => string | null) | null,
    isNew: boolean,
  ): SocketProbe {
    const { topics, sender: subscriber } = this
    return new SocketProbe(this, { topics, subscriber, namer, isNew })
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
