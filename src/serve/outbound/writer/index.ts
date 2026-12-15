import { ByteBuf } from '../../../buffer/index.ts'
import { type Flushable, FlushScheduler } from '../../../channel/flush/index.ts'
import { QueueFullError } from '../../../channel/outbound/error/index.ts'
import type {
  Outbound,
  OutboundEvents,
  OutboundFactory,
  OutboundLimits,
} from '../../../channel/outbound/index.ts'
import type { Transport } from '../../../channel/transport/index.ts'
import { BinaryWebSocketFrame } from '../../../codec/websocket/frame/binary/index.ts'
import { CloseWebSocketFrame } from '../../../codec/websocket/frame/close/index.ts'
import { PingWebSocketFrame } from '../../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../../codec/websocket/frame/pong/index.ts'
import { TextWebSocketFrame } from '../../../codec/websocket/frame/text/index.ts'
import type { TopicSubscriber, WebSocketTopics } from '../../topics/index.ts'
import { WebSocketTransport } from '../../transport/index.ts'
import { MessageBacklog } from '../backlog/index.ts'
import { ControlMessage } from '../control/message/index.ts'
import { sendMessage } from '../delivery/index.ts'
import type { QueuedMessage } from '../queued/index.ts'
import type { WebSocketSink } from '../sink/index.ts'
import { OutboundSubscriptions } from '../subscriptions/index.ts'
import { FlushWaiters } from '../waiters/index.ts'

/**
 * Messages waiting for a native WebSocket, one write is one message
 * @class
 */
export class WebSocketOutbound implements Outbound, Flushable, TopicSubscriber {
  /**
   * Due outbounds grouped by joined topic
   */
  private static readonly dueByTopic: Map<string, Set<WebSocketOutbound>> =
    new Map<string, Set<WebSocketOutbound>>()

  /**
   * Outbound currently inside a read callback, or null
   */
  private static active: WebSocketOutbound | null = null

  /**
   * Stands in for a message that's gone
   */
  private static readonly gone: Uint8Array = new Uint8Array(0)

  /**
   * Last string measured across outbounds for shared text broadcasts
   */
  private static lastText = ''

  /**
   * UTF-8 byte length of lastText
   */
  private static lastTextBytes = 0

  /**
   * Builds one for a channel on a native WebSocket
   * @param transport has to be a WebSocketTransport
   * @param limits water marks, cap and delay
   * @param events who hears about writability and failures
   */
  public static readonly of: OutboundFactory = (
    transport: Transport,
    limits: OutboundLimits,
    events: OutboundEvents,
  ): WebSocketOutbound => {
    if (!(transport instanceof WebSocketTransport)) {
      throw new TypeError('Transport is not a WebSocket')
    }

    const outbound = new WebSocketOutbound(
      transport.socket,
      transport.topics,
      limits,
      events,
    )
    transport.attach(outbound)
    return outbound
  }

  /**
   * Sends due flushes for subscribers of a topic, or all due flushes
   * @param topic target topic to scope flushes to
   */
  public static readonly settle = (topic?: string): void => {
    const active = WebSocketOutbound.active
    if (
      active !== null &&
      (topic === undefined || active.subscriptions.has(topic))
    ) {
      active.send()
    }

    if (WebSocketOutbound.dueByTopic.size === 0) return

    if (topic !== undefined) {
      const group = WebSocketOutbound.dueByTopic.get(topic)
      if (group === undefined) return

      for (const outbound of group) outbound.send()
      return
    }

    for (const group of WebSocketOutbound.dueByTopic.values()) {
      for (const outbound of group) outbound.send()
    }
  }

  /**
   * The native socket
   */
  private readonly socket: WebSocketSink

  /**
   * Water marks, cap and delay
   */
  private readonly limits: OutboundLimits

  /**
   * Who hears about writability and failures
   */
  private readonly events: OutboundEvents

  /**
   * Sends the queue inside a cork
   */
  private readonly sender: () => void

  /**
   * Topic subscriptions and parking state
   */
  private readonly subscriptions: OutboundSubscriptions

  /**
   * People waiting on flushed(), or null
   */
  private waiters: FlushWaiters | null

  /**
   * Messages waiting beyond the single pending slot, or null
   */
  private backlog: MessageBacklog | null

  /**
   * Single waiting message before the backlog is used, or null
   */
  private pending: QueuedMessage | null

  /**
   * Exact byte length of the single waiting message
   */
  private pendingSize: number

  /**
   * Whether the single waiting message is lent for the read
   */
  private pendingLent: boolean

  /**
   * Accounted bytes waiting in total, at least 1 per message
   */
  private size: number

  /**
   * Accounted bytes Bun has taken
   */
  private accounted: number

  /**
   * Bytes Bun has taken
   */
  private written: number

  /**
   * Whether it's below the high water mark
   */
  private writable: boolean

  /**
   * Whether a flush was asked for and not yet sent
   */
  private wanted: boolean

  /**
   * Whether this outbound is currently tracked in the shared due map
   */
  private inDue: boolean

  /**
   * Whether the channel's own read is running
   */
  private inside: boolean

  /**
   * Whether Bun pushed back and a drain is due
   */
  private blocked: boolean

  /**
   * Error it stopped with, or null
   */
  private failure: Error | null

  /**
   * Most recent inbound text string cached for echo sizing, or null
   */
  private notedText: string | null

  /**
   * Precomputed UTF-8 byte length of notedText
   */
  private notedTextBytes: number

  /**
   * @param socket the native socket
   * @param topics shared by every channel on the server
   * @param limits water marks, cap and delay
   * @param events who hears about writability and failures
   */
  public constructor(
    socket: WebSocketSink,
    topics: WebSocketTopics,
    limits: OutboundLimits,
    events: OutboundEvents,
  ) {
    this.socket = socket
    this.limits = limits
    this.events = events
    this.sender = (): void => {
      this.pushAll()
    }
    this.subscriptions = new OutboundSubscriptions(socket, topics, this)
    this.waiters = null
    this.backlog = null
    this.pending = null
    this.pendingSize = 0
    this.pendingLent = false
    this.size = 0
    this.accounted = 0
    this.written = 0
    this.writable = true
    this.wanted = false
    this.inDue = false
    this.inside = false
    this.blocked = false
    this.failure = null
    this.notedText = null
    this.notedTextBytes = 0
  }

  /**
   * Remembers the UTF-8 byte length of the active inbound text message
   * @param text inbound text message
   * @param bytes exact UTF-8 byte length
   */
  public noteTextSize(text: string, bytes: number): void {
    this.notedText = text
    this.notedTextBytes = bytes
  }

  /**
   * Drops the cached inbound text reference after the read finishes
   */
  public clearTextSize(): void {
    this.notedText = null
    this.notedTextBytes = 0
  }

  /**
   * Whether it's below the high water mark and Bun isn't pushing back
   */
  public get isWritable(): boolean {
    return this.writable
  }

  /**
   * Bytes waiting to go to Bun
   */
  public get pendingBytes(): number {
    return this.size
  }

  /**
   * Bytes Bun has taken so far
   */
  public get writtenBytes(): number {
    return this.written
  }

  /**
   * Always empty, messages never stage
   */
  public get stagingBuffer(): Uint8Array {
    return WebSocketOutbound.gone
  }

  /**
   * Whether its topics are off Bun
   */
  public get isParked(): boolean {
    return this.subscriptions.isParked
  }

  /**
   * Bytes Bun still holds for the socket
   */
  public get bufferedAmount(): number {
    return this.socket.readyState === 1 ? this.socket.getBufferedAmount() : 0
  }

  /**
   * Queues a frame, bytes or text as one message
   * @param message a frame, a ByteBuf, bytes or a string
   */
  public write(message: unknown): void {
    if (typeof message === 'string') {
      this.add(message, this.measureText(message), false)
      return
    }

    if (message instanceof TextWebSocketFrame) {
      const text = message.text()
      const known = message.textByteLength
      const bytes = known >= 0 ? known : this.measureText(text)
      this.add(text, bytes, false)
      return
    }

    if (message instanceof BinaryWebSocketFrame) {
      this.addBuffer(message.content)
      return
    }

    if (message instanceof Uint8Array) {
      this.add(message, message.length, false)
      return
    }

    if (message instanceof ByteBuf) {
      this.addBuffer(message)
      return
    }

    this.writeControl(message)
  }

  /**
   * Messages can't be written into directly
   */
  public reserve(): number {
    return -1
  }

  /**
   * Nothing is ever reserved
   */
  public commit(): void {
    return
  }

  /**
   * Asks for everything queued to go out, at the end of the read or turn
   */
  public flush(): void {
    if (this.failure !== null || this.size === 0 || this.wanted) return

    this.wanted = true
    if (this.limits.flushDelay > 0) {
      if (this.subscriptions.hasAny) this.trackDue()

      FlushScheduler.shared.later(this, this.limits.flushDelay)
      return
    }

    if (this.inside && WebSocketOutbound.active === this) return

    if (this.subscriptions.hasAny) this.trackDue()
    if (!this.inside) FlushScheduler.shared.schedule(this)
  }

  /**
   * Notes the channel's own read starting or ending
   * @param reading whether it's inside a read
   */
  public reading(reading: boolean): void {
    this.inside = reading
    if (reading) {
      WebSocketOutbound.active ??= this
      return
    }

    if (WebSocketOutbound.active === this) WebSocketOutbound.active = null
    if (this.limits.flushDelay === 0) this.send()
    if (this.hasLent()) this.keep()
  }

  /**
   * Sends right away what a flush asked for
   */
  public send(): void {
    if (!this.wanted) return

    this.wanted = false
    this.untrackDue()
    if (this.failure !== null || this.blocked) return

    this.push()
    if (!this.inside && this.hasLent()) this.keep()
  }

  /**
   * Carries on after Bun emptied its buffer
   */
  public drain(): void {
    if (
      this.failure !== null ||
      (!this.blocked && !this.subscriptions.isParked)
    ) {
      return
    }

    this.blocked = false
    this.push()
    this.keep()
  }

  /**
   * Settles once everything queued so far is with Bun
   */
  public flushed(): Promise<void> {
    if (this.failure !== null) return Promise.reject(this.failure)
    if (this.size === 0) return Promise.resolve()

    this.waiters ??= new FlushWaiters()
    return this.waiters.wait(this.accounted + this.size)
  }

  /**
   * Drops everything waiting, leaves its topics and refuses later writes
   * @param error why it stopped
   */
  public fail(error: Error): void {
    if (this.failure !== null) return

    this.failure = error
    this.wanted = false
    this.untrackDue()

    FlushScheduler.shared.cancel(this)
    this.subscriptions.clear()
    this.backlog?.clear()
    this.backlog = null
    this.pending = null
    this.pendingSize = 0
    this.pendingLent = false
    this.size = 0
    this.waiters?.fail(error)
    this.waiters = null
  }

  /**
   * Queues a published message and sends it with the next flush
   * @param message what was published
   * @param bytes precomputed byte length of the message
   */
  public post(message: Uint8Array | string, bytes?: number): void {
    const length =
      bytes ??
      (typeof message === 'string'
        ? Buffer.byteLength(message, 'utf8')
        : message.length)
    this.add(message, length, false)
    this.flush()
  }

  /**
   * Moves its topics off Bun for now
   */
  public park(): void {
    if (this.failure !== null) return

    this.subscriptions.park()
  }

  /**
   * Starts getting a topic
   * @param topic the topic
   */
  public subscribe(topic: string): boolean {
    if (this.failure !== null) return false

    const result = this.subscriptions.subscribe(topic)
    if (
      this.wanted &&
      (this.limits.flushDelay > 0 ||
        !this.inside ||
        WebSocketOutbound.active !== this)
    ) {
      if (this.inDue) {
        WebSocketOutbound.addDueTopic(topic, this)
      } else {
        this.trackDue()
      }
    }

    return result
  }

  /**
   * Stops getting a topic
   * @param topic the topic
   */
  public unsubscribe(topic: string): boolean {
    const result = this.subscriptions.unsubscribe(topic)
    if (this.inDue) {
      WebSocketOutbound.removeDueTopic(topic, this)
      if (!this.subscriptions.hasAny) this.inDue = false
    }

    return result
  }

  /**
   * Whether it's on a topic
   * @param topic the topic
   */
  public isSubscribed(topic: string): boolean {
    return this.subscriptions.has(topic)
  }

  /**
   * Returns the UTF-8 byte length of a string using recent single-entry caches
   * @param text message string to measure
   */
  private measureText(text: string): number {
    if (text === WebSocketOutbound.lastText) {
      return WebSocketOutbound.lastTextBytes
    }

    if (text === this.notedText) {
      return this.notedTextBytes
    }

    const bytes = Buffer.byteLength(text, 'utf8')
    WebSocketOutbound.lastText = text
    WebSocketOutbound.lastTextBytes = bytes
    return bytes
  }

  /**
   * Unwraps a control frame and queues it
   * @param message control frame to queue
   */
  private writeControl(message: unknown): void {
    if (message instanceof PingWebSocketFrame) {
      const control = ControlMessage.ping(
        message.content.toUint8Array().slice(),
      )
      this.add(control, control.size, false)
    } else if (message instanceof PongWebSocketFrame) {
      const control = ControlMessage.pong(
        message.content.toUint8Array().slice(),
      )
      this.add(control, control.size, false)
    } else if (message instanceof CloseWebSocketFrame) {
      const control = ControlMessage.close(
        message.statusCode ?? 1000,
        message.reasonText,
      )
      this.add(control, control.size, false)
    } else {
      throw new TypeError('Message type is not supported')
    }
  }

  /**
   * Queues a ByteBuf's readable bytes
   * @param buffer what to send
   */
  private addBuffer(buffer: ByteBuf): void {
    const bytes = buffer.toUint8Array()
    if (!buffer.sharesBacking) {
      this.add(bytes, bytes.length, false)
      return
    }

    if (this.inside) {
      this.add(bytes, bytes.length, true)
      return
    }

    this.add(bytes.slice(), bytes.length, false)
  }

  /**
   * Queues one message, failing the channel if the queue is full
   * @param message what to send
   * @param bytes exact byte length of the message
   * @param lent whether it goes back to its owner after the read
   */
  private add(message: QueuedMessage, bytes: number, lent: boolean): void {
    if (this.failure !== null) return

    const weight = bytes === 0 ? 1 : bytes
    if (this.size + weight > this.limits.maxPendingBytes) {
      this.events.failed(new QueueFullError())
      return
    }

    if (
      this.pending === null &&
      (this.backlog === null || this.backlog.isEmpty)
    ) {
      this.pending = message
      this.pendingSize = bytes
      this.pendingLent = lent
      this.size += weight
      if (this.writable && this.size > this.limits.highWaterMark) {
        this.refresh()
      }

      return
    }

    this.backlog ??= new MessageBacklog()
    if (this.pending !== null) {
      this.backlog.push(this.pending, this.pendingSize, this.pendingLent)
      this.pending = null
      this.pendingSize = 0
      this.pendingLent = false
    }

    this.backlog.push(message, bytes, lent)
    this.size += weight
    if (this.writable && this.size > this.limits.highWaterMark) this.refresh()
  }

  /**
   * Hands queued messages to Bun, corked if there's more than one
   */
  private push(): void {
    if (this.pending !== null) {
      this.pushPending(this.pending)
      return
    }

    if (this.inside || (this.backlog?.length ?? 0) < 2) {
      this.pushAll()
      return
    }

    this.socket.cork(this.sender)
  }

  /**
   * Hands the single waiting message straight to Bun
   * @param message the waiting message
   */
  private pushPending(message: QueuedMessage): void {
    const bytes = this.pendingSize
    const weight = bytes === 0 ? 1 : bytes

    if (typeof message === 'string' || message instanceof Uint8Array) {
      const sent =
        typeof message === 'string'
          ? this.socket.sendTextSized !== undefined
            ? this.socket.sendTextSized(message, bytes)
            : this.socket.sendText(message)
          : this.socket.sendBinary(message)
      if (
        sent > 0 ||
        (sent === 0 && bytes === 0 && this.socket.readyState === 1)
      ) {
        this.pending = null
        this.pendingSize = 0
        this.pendingLent = false
        this.written += bytes
        this.accounted += weight
        this.size -= weight
        if (this.waiters !== null) this.waiters.settle(this.accounted)
        if (this.subscriptions.isParked || !this.writable) this.caughtUp()
        return
      }

      if (sent < 0) {
        this.completePending(bytes, weight)
        this.block()
        return
      }

      if (this.socket.readyState !== 1) {
        this.events.failed(new Error('Channel is closed'))
        return
      }

      this.block()
      return
    }

    const status = sendMessage(this.socket, message)
    if (status === 'closed') {
      this.events.failed(new Error('Channel is closed'))
      return
    }

    if (status === 'refused') {
      this.block()
      return
    }

    this.completePending(bytes, weight)
    if (message.kind === 'close') {
      this.fail(new Error('Channel is closed'))
      return
    }

    if (status === 'taken') {
      this.block()
      return
    }

    this.caughtUp()
  }

  /**
   * Clears the pending slot and updates accounted totals
   * @param bytes exact byte length sent
   * @param weight accounted byte weight
   */
  private completePending(bytes: number, weight: number): void {
    this.pending = null
    this.pendingSize = 0
    this.pendingLent = false
    this.written += bytes
    this.accounted += weight
    this.size -= weight
    if (this.waiters !== null) this.waiters.settle(this.accounted)
  }

  /**
   * Hands messages to Bun while it keeps taking them
   */
  private pushAll(): void {
    const backlog = this.backlog
    while (backlog !== null && !backlog.isEmpty && this.failure === null) {
      const message = backlog.peek()
      if (message === undefined) break

      const status = sendMessage(this.socket, message, backlog.peekSize())
      if (status === 'closed') {
        this.events.failed(new Error('Channel is closed'))
        return
      }

      if (status === 'refused') {
        this.block()
        return
      }

      this.consume(backlog)
      if (message instanceof ControlMessage && message.kind === 'close') {
        this.fail(new Error('Channel is closed'))
        return
      }

      if (status === 'taken') {
        this.block()
        return
      }
    }

    this.caughtUp()
  }

  /**
   * Lets go of the oldest queued message once Bun took it
   * @param backlog active overflow queue
   */
  private consume(backlog: MessageBacklog): void {
    const bytes = backlog.shift()
    const weight = bytes === 0 ? 1 : bytes
    this.written += bytes
    this.accounted += weight
    this.size -= weight
    if (this.waiters !== null) this.waiters.settle(this.accounted)
  }

  /**
   * Notes that Bun pushed back and takes the topics off it
   */
  private block(): void {
    this.blocked = true
    this.park()
    this.refresh()
  }

  /**
   * Hands topics back to Bun once nothing waits here
   */
  private caughtUp(): void {
    if (this.subscriptions.isParked) {
      this.subscriptions.unpark(this.bufferedAmount)
    }

    this.refresh()
  }

  /**
   * Whether any waiting message borrows a read buffer
   */
  private hasLent(): boolean {
    return (
      this.pendingLent || (this.backlog !== null && this.backlog.lending > 0)
    )
  }

  /**
   * Copies lent messages still waiting
   */
  private keep(): void {
    if (this.pendingLent) {
      if (this.pending instanceof Uint8Array) {
        this.pending = this.pending.slice()
      }

      this.pendingLent = false
    }

    this.backlog?.keep()
  }

  /**
   * Registers this outbound as due on every joined topic
   */
  private trackDue(): void {
    const joined = this.subscriptions.joined
    if (joined === null || joined.size === 0) return

    this.inDue = true
    for (const topic of joined) {
      WebSocketOutbound.addDueTopic(topic, this)
    }
  }

  /**
   * Removes this outbound from every topic's due set
   */
  private untrackDue(): void {
    if (!this.inDue) return

    this.inDue = false
    const joined = this.subscriptions.joined
    if (joined === null) return

    for (const topic of joined) {
      WebSocketOutbound.removeDueTopic(topic, this)
    }
  }

  /**
   * Adds an outbound to a topic's due set
   * @param topic topic name
   * @param outbound due outbound
   */
  private static addDueTopic(topic: string, outbound: WebSocketOutbound): void {
    let group = WebSocketOutbound.dueByTopic.get(topic)
    if (group === undefined) {
      group = new Set<WebSocketOutbound>()
      WebSocketOutbound.dueByTopic.set(topic, group)
    }

    group.add(outbound)
  }

  /**
   * Removes an outbound from a topic's due set
   * @param topic topic name
   * @param outbound due outbound
   */
  private static removeDueTopic(
    topic: string,
    outbound: WebSocketOutbound,
  ): void {
    const group = WebSocketOutbound.dueByTopic.get(topic)
    if (group === undefined) return

    group.delete(outbound)
    if (group.size === 0) WebSocketOutbound.dueByTopic.delete(topic)
  }

  /**
   * Works out writability and tells the channel if it changed
   */
  private refresh(): void {
    const writable =
      !this.blocked &&
      (this.writable
        ? this.size <= this.limits.highWaterMark
        : this.size < this.limits.lowWaterMark)
    if (writable === this.writable) return

    this.writable = writable
    this.events.writability(writable)
  }
}
