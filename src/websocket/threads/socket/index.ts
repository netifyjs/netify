import type { ByteBuf } from '../../../buffer/index.ts'
import type {
  RuntimeWebSocket,
  RuntimeWebSocketHandler,
} from '../../../runtime/types/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import { ThreadPeer } from '../../../threads/peer/index.ts'
import type { WebSocketState } from '../../transport/index.ts'
import type { WebSocketThreadLink } from '../link/index.ts'

/**
 * Stands in for a WebSocket held by a connection thread
 * @class
 */
export class WebSocketThreadSocket
  extends ThreadPeer
  implements RuntimeWebSocket<WebSocketState>
{
  /**
   * Whether it groups sends by itself
   */
  public readonly isBatching: boolean

  /**
   * State attached during the upgrade
   */
  public data: WebSocketState

  /**
   * Thread holding the real socket
   */
  private readonly holder: WebSocketThreadLink

  /**
   * Lifecycle callbacks
   */
  private readonly handler: RuntimeWebSocketHandler<WebSocketState>

  /**
   * Topics it's on, or null
   */
  private topics: Set<string> | null

  /**
   * @param link thread holding the real socket
   * @param id its id on that thread
   * @param data state attached during the upgrade
   * @param handler lifecycle callbacks
   */
  public constructor(
    link: WebSocketThreadLink,
    id: number,
    data: WebSocketState,
    handler: RuntimeWebSocketHandler<WebSocketState>,
  ) {
    super(link, id)

    this.isBatching = true
    this.holder = link
    this.data = data
    this.handler = handler
    this.topics = null
  }

  /**
   * Peer IP
   */
  public get remoteAddress(): string {
    return this.data.address
  }

  /**
   * Same states as a browser WebSocket
   */
  public get readyState(): number {
    return this.state
  }

  /**
   * Sends a binary message, 0 if it was turned down
   * @param bytes the message
   */
  public sendBinary(bytes: Uint8Array): number {
    if (!this.takes()) return 0

    this.link.outbox.bytes(ThreadKind.binary, this.id, bytes)
    this.count(bytes.length)
    return bytes.length
  }

  /**
   * Sends part of an array as a binary message, 0 if it was turned down
   * @param bytes where the message is
   * @param start its first byte
   * @param size how long it is
   */
  public sendRange(bytes: Uint8Array, start: number, size: number): number {
    if (!this.takes()) return 0

    this.link.outbox.range(ThreadKind.binary, this.id, bytes, start, size)
    this.count(size)
    return size
  }

  /**
   * Sends a text message, 0 if it was turned down
   * @param text the message
   */
  public sendText(text: string): number {
    if (!this.takes()) return 0

    const size = this.link.outbox.text(ThreadKind.text, this.id, text)
    this.count(size)
    return size
  }

  /**
   * Sends a ping, 0 if it was turned down
   * @param bytes its payload
   */
  public ping(bytes: Uint8Array = new Uint8Array(0)): number {
    if (!this.takes()) return 0

    this.link.outbox.bytes(ThreadKind.ping, this.id, bytes)
    this.count(bytes.length)
    return bytes.length + 2
  }

  /**
   * Sends a pong, 0 if it was turned down
   * @param bytes its payload
   */
  public pong(bytes: Uint8Array = new Uint8Array(0)): number {
    if (!this.takes()) return 0

    this.link.outbox.bytes(ThreadKind.pong, this.id, bytes)
    this.count(bytes.length)
    return bytes.length + 2
  }

  /**
   * Closes it once everything sent so far is out
   * @param code RFC 6455 status
   * @param reason close reason
   */
  public close(code = 1000, reason = ''): void {
    if (this.state !== 1) return

    this.state = 2
    this.link.outbox.closing(this.id, code, reason)
    this.abandon()
  }

  /**
   * Runs the sends, they share a batch anyway
   * @param callback does the sends
   */
  public cork(callback: () => void): void {
    callback()
  }

  /**
   * Joins a topic
   * @param topic the topic
   */
  public subscribe(topic: string): void {
    if (this.state === 3) return

    this.topics ??= new Set<string>()
    if (this.topics.has(topic)) return

    this.topics.add(topic)
    this.holder.join(topic)
    this.link.outbox.text(ThreadKind.subscribe, this.id, topic)
  }

  /**
   * Leaves a topic
   * @param topic the topic
   */
  public unsubscribe(topic: string): void {
    if (!(this.topics?.delete(topic) ?? false)) return

    this.holder.leave(topic)
    this.link.outbox.text(ThreadKind.unsubscribe, this.id, topic)
  }

  /**
   * Whether it's on a topic
   * @param topic the topic
   */
  public isSubscribed(topic: string): boolean {
    return this.topics?.has(topic) ?? false
  }

  /**
   * Sends to everyone else on a topic
   * @param topic the topic
   * @param message bytes or text
   */
  public publish(topic: string, message: Uint8Array | string): number {
    return this.holder.publishFrom(this.id, topic, message)
  }

  /**
   * Hands a text message to the channel
   * @param text the message
   * @param size its UTF-8 size
   */
  public receiveText(text: string, size: number): void {
    if (this.isHeld) {
      this.hold((): void => {
        this.handler.message(this, text, size)
      })
      return
    }

    this.handler.message(this, text, size)
  }

  /**
   * Hands a binary message to the channel
   * @param batch positioned at the message
   * @param size how long it is
   */
  public receiveBinary(batch: ByteBuf, size: number): void {
    if (this.isHeld) {
      const message = batch.readSlice(size).copy()
      this.hold((): void => {
        this.data.channel?.receiveSlice(message, size)
      })
      return
    }

    this.data.channel?.receiveSlice(batch, size)
  }

  /**
   * Hands a ping to the channel
   * @param bytes its payload
   */
  public receivePing(bytes: Uint8Array): void {
    if (!this.isHeld) {
      this.handler.ping?.(this, bytes)
      return
    }

    const kept = bytes.slice()
    this.hold((): void => {
      this.handler.ping?.(this, kept)
    })
  }

  /**
   * Hands a pong to the channel
   * @param bytes its payload
   */
  public receivePong(bytes: Uint8Array): void {
    if (!this.isHeld) {
      this.handler.pong?.(this, bytes)
      return
    }

    const kept = bytes.slice()
    this.hold((): void => {
      this.handler.pong?.(this, kept)
    })
  }

  /**
   * Notes that the upgrade finished
   */
  public opened(): void {
    if (this.state !== 0) return

    this.state = 1
    this.handler.open(this)
  }

  /**
   * Notes that the real socket is gone
   * @param code RFC 6455 status
   * @param reason close reason
   */
  public ended(code: number, reason: string): void {
    this.finish((): void => {
      for (const topic of this.topics ?? []) this.holder.leave(topic)
      this.topics = null

      this.handler.close(this, code, reason)
    })
  }

  /**
   * Notes that the thread died with the real socket
   */
  public lost(): void {
    this.ended(1006, '')
  }

  /**
   * Tells the channel it can send again
   */
  protected drained(): void {
    this.handler.drain?.(this)
  }
}
