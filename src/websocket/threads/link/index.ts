import type { ByteBuf } from '../../../buffer/index.ts'
import { QueueFullError } from '../../../channel/outbound/error/index.ts'
import type {
  RuntimeHeadersInit,
  RuntimeThread,
  RuntimeWebSocketHandler,
} from '../../../runtime/types/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import {
  ThreadLink,
  type ThreadLinkEvents,
} from '../../../threads/link/index.ts'
import type { WebSocketState } from '../../transport/index.ts'
import { WebSocketThreadSocket } from '../socket/index.ts'
import type { WebSocketThreadUpgrade } from '../upgrade/index.ts'

/**
 * What a link asks the server
 */
export type WebSocketThreadEvents = {
  /**
   * Decides on a request
   */
  requested(
    link: WebSocketThreadLink,
    id: number,
    upgrade: WebSocketThreadUpgrade,
  ): void

  /**
   * Publishes for a socket
   */
  published(
    link: WebSocketThreadLink,
    id: number,
    topic: string,
    message: Uint8Array | string,
  ): number
}

/**
 * The main thread's side of a thread holding WebSockets
 * @class
 */
export class WebSocketThreadLink extends ThreadLink<WebSocketThreadSocket> {
  /**
   * Lifecycle callbacks for its sockets
   */
  private readonly handler: RuntimeWebSocketHandler<WebSocketState>

  /**
   * What it asks the server
   */
  private readonly server: WebSocketThreadEvents

  /**
   * Subscribers on each topic
   */
  private readonly topics: Map<string, number>

  /**
   * @param thread the thread
   * @param events who it reports to
   * @param handler lifecycle callbacks for its sockets
   * @param server what it asks the server
   */
  public constructor(
    thread: RuntimeThread,
    events: ThreadLinkEvents,
    handler: RuntimeWebSocketHandler<WebSocketState>,
    server: WebSocketThreadEvents,
  ) {
    super(thread, 'websocket', events)

    this.handler = handler
    this.server = server
    this.topics = new Map<string, number>()
  }

  /**
   * Lets a request in
   * @param id the request
   * @param data state for its socket
   * @param headers extra headers for the 101
   */
  public accept(
    id: number,
    data: WebSocketState,
    headers: RuntimeHeadersInit | undefined,
  ): boolean {
    if (this.isGone) return false

    const extra =
      headers === undefined
        ? ''
        : JSON.stringify([...new Headers(headers as [string, string][])])
    this.peers.set(id, new WebSocketThreadSocket(this, id, data, this.handler))
    this.outbox.text(ThreadKind.accept, id, extra)
    return true
  }

  /**
   * Lets the thread send its last answers before it goes
   */
  protected override retire(): void {
    this.part()
    this.outbox.signal(ThreadKind.leave, 0)
  }

  /**
   * Turns a request away
   * @param id the request
   * @param status HTTP status to answer with
   */
  public reject(id: number, status: number): void {
    this.outbox.count(ThreadKind.reject, id, status)
  }

  /**
   * Notes one more subscriber
   * @param topic the topic
   */
  public join(topic: string): void {
    this.topics.set(topic, (this.topics.get(topic) ?? 0) + 1)
  }

  /**
   * Notes one less subscriber
   * @param topic the topic
   */
  public leave(topic: string): void {
    const left = (this.topics.get(topic) ?? 1) - 1
    if (left <= 0) this.topics.delete(topic)
    else this.topics.set(topic, left)
  }

  /**
   * Subscribers on a topic
   * @param topic the topic
   */
  public subscriberCount(topic: string): number {
    return this.topics.get(topic) ?? 0
  }

  /**
   * Whether a socket is the only one here on a topic
   * @param id the socket
   * @param topic the topic
   */
  public isAlone(id: number, topic: string): boolean {
    return (
      this.subscriberCount(topic) === 1 &&
      this.peers.get(id)?.isSubscribed(topic) === true
    )
  }

  /**
   * Publishes for one of its sockets
   * @param id the socket
   * @param topic the topic
   * @param message bytes or text
   */
  public publishFrom(
    id: number,
    topic: string,
    message: Uint8Array | string,
  ): number {
    return this.server.published(this, id, topic, message)
  }

  /**
   * Publishes to its sockets on a topic
   * @param kind text or bytes
   * @param except socket that doesn't get it, or 0
   * @param topic the topic
   * @param content copied into the batch
   */
  public publish(
    kind: number,
    except: number,
    topic: string,
    content: Uint8Array,
  ): void {
    const batch = this.outbox.begin(kind, except)
    const start = batch.writerIndex
    const size = batch.writeUint32(0).writeString(topic)

    batch.setUint32(start, size)
    batch.writeBytes(content)
    this.outbox.commit()
  }

  /**
   * Handles one record
   * @param kind what it means
   * @param id socket or request it's about
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  protected receive(
    kind: number,
    id: number,
    size: number,
    batch: ByteBuf,
  ): void {
    if (kind === ThreadKind.leave) {
      this.end()
      return
    }

    if (kind === ThreadKind.request) {
      this.server.requested(
        this,
        id,
        JSON.parse(batch.readString(size)) as WebSocketThreadUpgrade,
      )
      return
    }

    const socket = this.peers.get(id)
    if (socket === undefined) return

    switch (kind) {
      case ThreadKind.text:
        socket.receiveText(batch.readString(size), size)
        return
      case ThreadKind.binary:
        socket.receiveBinary(batch, size)
        return
      case ThreadKind.open:
        if (this.isClosing) this.outbox.closing(id, 1001, '')
        else socket.opened()
        return
      case ThreadKind.close:
        socket.ended(batch.readUint16(), batch.readString(size - 2))
        this.forget(id)
        return
      case ThreadKind.busy:
        socket.backedUp(batch.readUint32())
        return
      case ThreadKind.ready:
        socket.backedUp(0)
        return
      case ThreadKind.check:
        socket.checked()
        return
      case ThreadKind.ping:
        socket.receivePing(WebSocketThreadLink.view(batch, size))
        return
      case ThreadKind.pong:
        socket.receivePong(WebSocketThreadLink.view(batch, size))
        return
      case ThreadKind.overflow:
        socket.data.channel?.pipeline.fireExceptionCaught(new QueueFullError())
    }
  }
}
