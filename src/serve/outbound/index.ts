import { ByteBuf } from '../../buffer/index.ts'
import { type Flushable, FlushScheduler } from '../../channel/flush/index.ts'
import { QueueFullError } from '../../channel/outbound/error/index.ts'
import type {
  Outbound,
  OutboundEvents,
  OutboundFactory,
  OutboundLimits,
} from '../../channel/outbound/index.ts'
import type { Transport } from '../../channel/transport/index.ts'
import { BinaryWebSocketFrame } from '../../codec/websocket/frame/binary/index.ts'
import { CloseWebSocketFrame } from '../../codec/websocket/frame/close/index.ts'
import { PingWebSocketFrame } from '../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../codec/websocket/frame/pong/index.ts'
import { TextWebSocketFrame } from '../../codec/websocket/frame/text/index.ts'
import { RingQueue } from '../../queue/index.ts'
import type { TopicSubscriber, WebSocketTopics } from '../topics/index.ts'
import { WebSocketTransport } from '../transport/index.ts'
import { ControlMessage } from './control/index.ts'

export { ControlMessage } from './control/index.ts'
export type { ControlKind } from './control/index.ts'

/**
 * The parts of a native socket the outbound side uses
 */
export type WebSocketSink = {
  /**
   * 1 while open
   */
  readonly readyState: number

  /**
   * Sends a binary message
   * @param bytes the message
   */
  sendBinary(bytes: Uint8Array): number

  /**
   * Sends a text message
   * @param text the message
   */
  sendText(text: string): number

  /**
   * Sends a ping
   * @param bytes its payload
   */
  ping(bytes: Uint8Array): number

  /**
   * Sends a pong
   * @param bytes its payload
   */
  pong(bytes: Uint8Array): number

  /**
   * Sends a close frame
   * @param code status
   * @param reason text
   */
  close(code: number, reason: string): void

  /**
   * Batches the sends made inside the callback
   * @param callback does the sends
   */
  cork(callback: () => void): unknown

  /**
   * Joins a topic
   * @param topic the topic
   */
  subscribe(topic: string): boolean

  /**
   * Leaves a topic
   * @param topic the topic
   */
  unsubscribe(topic: string): boolean

  /**
   * Bytes Bun still holds
   */
  getBufferedAmount(): number
}

/**
 * One message waiting, bytes go as binary and strings as text
 */
type Queued = Uint8Array | string | ControlMessage

/**
 * Someone waiting for the socket to take a certain number of bytes
 */
type Waiter = {
  /**
   * Total written bytes that settle it
   */
  readonly target: number

  /**
   * The promise handed out
   */
  readonly result: PromiseWithResolvers<undefined>
}

/**
 * Messages waiting for a native WebSocket, one write is one message
 * @class
 */
export class WebSocketOutbound implements Outbound, Flushable, TopicSubscriber {
  /**
   * Outbounds with a flush asked for and not yet sent
   */
  private static readonly due: Set<WebSocketOutbound> =
    new Set<WebSocketOutbound>()

  /**
   * Outbound currently inside a read callback, or null
   */
  private static active: WebSocketOutbound | null = null

  /**
   * Stands in for a message that's gone
   */
  private static readonly gone: Uint8Array = new Uint8Array(0)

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
      (topic === undefined || active.subscribed.has(topic))
    ) {
      active.send()
    }

    if (WebSocketOutbound.due.size === 0) return

    for (const outbound of WebSocketOutbound.due) {
      if (topic === undefined || outbound.subscribed.has(topic)) {
        outbound.send()
      }
    }
  }

  /**
   * Last string measured across outbounds for shared text broadcasts
   */
  private static lastText = ''

  /**
   * UTF-8 byte length of lastText
   */
  private static lastTextBytes = 0

  /**
   * The native socket
   */
  private readonly socket: WebSocketSink

  /**
   * Topic bookkeeping shared across the server
   */
  private readonly topics: WebSocketTopics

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
   * Topics it's on
   */
  private readonly subscribed: Set<string>

  /**
   * People waiting on flushed()
   */
  private readonly waiters: Waiter[]

  /**
   * Messages waiting beyond the single pending slot, or null
   */
  private queue: RingQueue<Queued> | null

  /**
   * Whether each queued message is lent for the read, or null
   */
  private lent: RingQueue<boolean> | null

  /**
   * Exact byte lengths lined up with queue, or null
   */
  private sizes: RingQueue<number> | null

  /**
   * Single waiting message before the queue is used, or null
   */
  private pending: Queued | null

  /**
   * Exact byte length of the single waiting message
   */
  private pendingSize: number

  /**
   * Whether the single waiting message is lent for the read
   */
  private pendingLent: boolean

  /**
   * Waiting messages that are still lent
   */
  private lending: number

  /**
   * Accounted bytes waiting in total, at least 1 per message
   */
  private size: number

  /**
   * Accounted bytes Bun has taken, for settling waiters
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
   * Whether this outbound is currently tracked in the shared due set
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
   * Whether its topics are off Bun
   */
  private parked: boolean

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
    this.topics = topics
    this.limits = limits
    this.events = events
    this.sender = (): void => {
      this.pushAll()
    }
    this.subscribed = new Set<string>()
    this.waiters = []
    this.queue = null
    this.lent = null
    this.sizes = null
    this.pending = null
    this.pendingSize = 0
    this.pendingLent = false
    this.lending = 0
    this.size = 0
    this.accounted = 0
    this.written = 0
    this.writable = true
    this.wanted = false
    this.inDue = false
    this.inside = false
    this.blocked = false
    this.parked = false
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
    return this.parked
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
      let bytes: number
      if (message === WebSocketOutbound.lastText) {
        bytes = WebSocketOutbound.lastTextBytes
      } else if (message === this.notedText) {
        bytes = this.notedTextBytes
      } else {
        bytes = Buffer.byteLength(message, 'utf8')
        WebSocketOutbound.lastText = message
        WebSocketOutbound.lastTextBytes = bytes
      }

      this.add(message, bytes, false)
    } else if (message instanceof Uint8Array) {
      this.add(message, message.length, false)
    } else if (message instanceof ByteBuf) {
      this.addBuffer(message)
    } else if (message instanceof BinaryWebSocketFrame) {
      this.addBuffer(message.content)
    } else if (message instanceof TextWebSocketFrame) {
      const text = message.text()
      const known = message.textByteLength
      const bytes =
        known >= 0
          ? known
          : text === this.notedText
            ? this.notedTextBytes
            : Buffer.byteLength(text, 'utf8')
      this.add(text, bytes, false)
    } else if (message instanceof PingWebSocketFrame) {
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
      if (this.subscribed.size > 0) {
        this.inDue = true
        WebSocketOutbound.due.add(this)
      }

      FlushScheduler.shared.later(this, this.limits.flushDelay)
      return
    }

    if (this.inside && WebSocketOutbound.active === this) return

    if (this.subscribed.size > 0) {
      this.inDue = true
      WebSocketOutbound.due.add(this)
    }

    if (!this.inside) FlushScheduler.shared.schedule(this)
  }

  /**
   * Notes the channel's own read starting or ending, sending what it flushed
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
    if (this.lending > 0) this.keep()
  }

  /**
   * Sends right away what a flush asked for
   */
  public send(): void {
    if (!this.wanted) return

    this.wanted = false
    if (this.inDue) {
      this.inDue = false
      WebSocketOutbound.due.delete(this)
    }

    if (this.failure !== null || this.blocked) return

    this.push()
    if (!this.inside && this.lending > 0) this.keep()
  }

  /**
   * Carries on after Bun emptied its buffer
   */
  public drain(): void {
    if (this.failure !== null || (!this.blocked && !this.parked)) return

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

    const target = this.accounted + this.size
    const last = this.waiters.at(-1)
    if (last?.target === target) return last.result.promise

    const result = Promise.withResolvers<undefined>()
    this.waiters.push({ target, result })
    return result.promise
  }

  /**
   * Drops everything waiting, leaves its topics and refuses later writes
   * @param error why it stopped
   */
  public fail(error: Error): void {
    if (this.failure !== null) return

    this.failure = error
    this.wanted = false
    if (this.inDue) {
      this.inDue = false
      WebSocketOutbound.due.delete(this)
    }

    FlushScheduler.shared.cancel(this)
    for (const topic of this.subscribed) this.topics.leave(topic, this)
    this.subscribed.clear()
    this.parked = false
    this.queue?.clear()
    this.lent?.clear()
    this.sizes?.clear()
    this.queue = null
    this.lent = null
    this.sizes = null
    this.pending = null
    this.pendingSize = 0
    this.pendingLent = false
    this.lending = 0
    this.size = 0
    for (const waiter of this.waiters.splice(0)) waiter.result.reject(error)
  }

  /**
   * Queues a published message and sends it with the next flush
   * @param message what was published, never changed afterwards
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
    if (this.parked || this.failure !== null) return

    this.parked = true
    for (const topic of this.subscribed) {
      this.socket.unsubscribe(topic)
      this.topics.park(topic, this)
    }
  }

  /**
   * Starts getting a topic
   * @param topic the topic
   */
  public subscribe(topic: string): boolean {
    if (this.failure !== null) return false

    this.subscribed.add(topic)
    if (this.wanted && !this.inDue) {
      this.inDue = true
      WebSocketOutbound.due.add(this)
    }

    this.topics.join(topic, this)
    if (!this.parked) return this.socket.subscribe(topic)

    this.topics.park(topic, this)
    return true
  }

  /**
   * Stops getting a topic
   * @param topic the topic
   */
  public unsubscribe(topic: string): boolean {
    if (!this.subscribed.delete(topic)) return false

    this.topics.leave(topic, this)
    return this.parked ? true : this.socket.unsubscribe(topic)
  }

  /**
   * Whether it's on a topic
   * @param topic the topic
   */
  public isSubscribed(topic: string): boolean {
    return this.subscribed.has(topic)
  }

  /**
   * Queues a ByteBuf's readable bytes, copying a pooled one outside a read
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
  private add(message: Queued, bytes: number, lent: boolean): void {
    if (this.failure !== null) return

    const weight = bytes === 0 ? 1 : bytes
    if (this.size + weight > this.limits.maxPendingBytes) {
      this.events.failed(new QueueFullError())
      return
    }

    if (this.pending === null && (this.queue === null || this.queue.isEmpty)) {
      this.pending = message
      this.pendingSize = bytes
      this.pendingLent = lent
      if (lent) this.lending += 1
      this.size += weight
      if (this.writable && this.size > this.limits.highWaterMark) {
        this.refresh()
      }

      return
    }

    let queue = this.queue
    let lentQueue = this.lent
    let sizes = this.sizes
    if (queue === null || lentQueue === null || sizes === null) {
      queue = new RingQueue<Queued>()
      lentQueue = new RingQueue<boolean>()
      sizes = new RingQueue<number>()
      this.queue = queue
      this.lent = lentQueue
      this.sizes = sizes
    }

    if (this.pending !== null) {
      queue.push(this.pending)
      lentQueue.push(this.pendingLent)
      sizes.push(this.pendingSize)
      this.pending = null
      this.pendingSize = 0
      this.pendingLent = false
    }

    queue.push(message)
    lentQueue.push(lent)
    sizes.push(bytes)
    if (lent) this.lending += 1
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

    if (this.inside || (this.queue?.length ?? 0) < 2) {
      this.pushAll()
      return
    }

    this.socket.cork(this.sender)
  }

  /**
   * Hands the single waiting message straight to Bun
   * @param message the waiting message
   */
  private pushPending(message: Queued): void {
    const bytes = this.pendingSize
    const weight = bytes === 0 ? 1 : bytes

    if (message instanceof Uint8Array || typeof message === 'string') {
      const sent =
        typeof message === 'string'
          ? this.socket.sendText(message)
          : this.socket.sendBinary(message)
      if (
        sent > 0 ||
        (sent === 0 && bytes === 0 && this.socket.readyState === 1)
      ) {
        this.pending = null
        this.pendingSize = 0
        if (this.pendingLent) {
          this.pendingLent = false
          this.lending -= 1
        }

        this.written += bytes
        this.accounted += weight
        this.size -= weight
        if (this.waiters.length > 0) this.settleWaiters()
        if (this.parked || !this.writable) this.caughtUp()
        return
      }

      if (sent < 0) {
        this.pending = null
        this.pendingSize = 0
        if (this.pendingLent) {
          this.pendingLent = false
          this.lending -= 1
        }

        this.written += bytes
        this.accounted += weight
        this.size -= weight
        if (this.waiters.length > 0) this.settleWaiters()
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

    const status = this.attempt(message)
    if (status === 'closed') {
      this.events.failed(new Error('Channel is closed'))
      return
    }

    if (status === 'refused') {
      this.block()
      return
    }

    this.pending = null
    this.pendingSize = 0
    if (this.pendingLent) {
      this.pendingLent = false
      this.lending -= 1
    }

    this.written += bytes
    this.accounted += weight
    this.size -= weight
    if (this.waiters.length > 0) this.settleWaiters()

    if (message instanceof ControlMessage && message.kind === 'close') {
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
   * Hands messages to Bun while it keeps taking them
   */
  private pushAll(): void {
    const queue = this.queue
    while (queue !== null && !queue.isEmpty && this.failure === null) {
      const message = queue.peek()
      if (message === undefined) break

      const status = this.attempt(message)
      if (status === 'closed') {
        this.events.failed(new Error('Channel is closed'))
        return
      }

      if (status === 'refused') {
        this.block()
        return
      }

      this.consume()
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
   * Hands one message to Bun and says what became of it
   * @param message what to send
   */
  private attempt(message: Queued): 'sent' | 'taken' | 'refused' | 'closed' {
    const socket = this.socket
    let status: number
    let size: number

    if (message instanceof Uint8Array) {
      status = socket.sendBinary(message)
      size = message.length
    } else if (typeof message === 'string') {
      status = socket.sendText(message)
      size = message.length
    } else if (message.kind === 'close') {
      socket.close(message.code, message.reason)
      return 'sent'
    } else {
      status =
        message.kind === 'ping'
          ? socket.ping(message.bytes)
          : socket.pong(message.bytes)
      size = message.bytes.length
    }

    if (status > 0) return 'sent'
    if (status < 0) return 'taken'
    if (socket.readyState !== 1) return 'closed'

    return size === 0 ? 'sent' : 'refused'
  }

  /**
   * Lets go of the oldest message once Bun took it
   */
  private consume(): void {
    const queue = this.queue
    const lent = this.lent
    const sizes = this.sizes
    if (queue === null || lent === null || sizes === null) return

    queue.shift()
    const bytes = sizes.shift() ?? 0
    const weight = bytes === 0 ? 1 : bytes
    if (lent.shift() === true) this.lending -= 1

    this.written += bytes
    this.accounted += weight
    this.size -= weight
    if (this.waiters.length > 0) this.settleWaiters()
  }

  /**
   * Settles anyone waiting on bytes Bun has now taken
   */
  private settleWaiters(): void {
    const waiters = this.waiters
    let settled = 0
    while (settled < waiters.length) {
      const waiter = waiters[settled]
      if (waiter === undefined || waiter.target > this.accounted) break

      waiter.result.resolve(undefined)
      settled += 1
    }

    if (settled === waiters.length) waiters.length = 0
    else if (settled > 0) waiters.splice(0, settled)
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
   * Hands topics back to Bun once nothing waits here and Bun is under its limit
   */
  private caughtUp(): void {
    if (this.parked && this.bufferedAmount <= this.topics.limit) {
      this.parked = false
      const open = this.socket.readyState === 1
      for (const topic of this.subscribed) {
        this.topics.unpark(topic, this)
        if (open) this.socket.subscribe(topic)
      }
    }

    this.refresh()
  }

  /**
   * Copies lent messages still waiting so their owner can reuse them
   */
  private keep(): void {
    if (this.lending === 0) return
    if (this.pending !== null) {
      if (this.pendingLent && this.pending instanceof Uint8Array) {
        this.pending = this.pending.slice()
        this.pendingLent = false
      }

      this.lending = 0
      return
    }

    const queue = this.queue
    const lent = this.lent
    const sizes = this.sizes
    if (queue !== null && lent !== null && sizes !== null) {
      const count = queue.length
      for (let index = 0; index < count; index++) {
        const message = queue.shift()
        const isLent = lent.shift() === true
        const bytes = sizes.shift() ?? 0
        if (message === undefined) break

        queue.push(
          isLent && message instanceof Uint8Array ? message.slice() : message,
        )
        lent.push(false)
        sizes.push(bytes)
      }
    }

    this.lending = 0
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
