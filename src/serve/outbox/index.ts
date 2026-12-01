import type { ServerWebSocket } from 'bun'

import type { WebSocketState } from '../transport/index.ts'

/**
 * One message waiting for the native socket
 */
export type OutgoingMessage =
  | {
      /**
       * Binary data, or a ping or pong
       */
      readonly kind: 'binary' | 'ping' | 'pong'

      /**
       * The payload
       */
      readonly bytes: Uint8Array
    }
  | {
      /**
       * Text
       */
      readonly kind: 'text'

      /**
       * The payload
       */
      readonly text: string
    }
  | {
      /**
       * A close, sent once everything before it has gone
       */
      readonly kind: 'close'

      /**
       * Close status
       */
      readonly code: number

      /**
       * Close reason
       */
      readonly reason: string
    }

/**
 * What happened to a send
 */
export type SendResult = 'sent' | 'queued' | 'full' | 'closed'

/**
 * Hooks for when the socket backs up and clears
 */
export type OutboxEvents = {
  /**
   * Bun pushed back, so further sends queue here
   */
  readonly blocked: () => void

  /**
   * Bun drained and everything queued has gone
   */
  readonly cleared: () => void
}

/**
 * Holds sends in order while Bun is backed up, so nothing gets dropped
 * @class
 */
export class WebSocketOutbox {
  /**
   * Default close wait in ms
   */
  public static readonly defaultCloseTimeout: number = 10_000

  /**
   * Outboxes with sends held for the end of this turn
   */
  private static waiting: WebSocketOutbox[] = []

  /**
   * Set while a release is due at the end of this turn
   */
  private static booked = false

  /**
   * The native socket
   */
  private readonly socket: ServerWebSocket<WebSocketState>

  /**
   * Most bytes allowed to wait here
   */
  private readonly limit: number

  /**
   * Backed up and cleared hooks
   */
  private readonly events: OutboxEvents

  /**
   * Messages waiting, from head onwards
   */
  private queue: OutgoingMessage[]

  /**
   * First message still waiting
   */
  private head: number

  /**
   * Bytes waiting
   */
  private queuedBytes: number

  /**
   * Bytes Bun has taken so far
   */
  private written: number

  /**
   * Set once Bun pushes back, cleared on drain
   */
  private backed: boolean

  /**
   * A close is on its way
   */
  private closing: boolean

  /**
   * Close wait in ms
   */
  private readonly closeTimeout: number

  /**
   * Backstop for a stuck close, or null
   */
  private timer: Timer | null

  /**
   * True while Bun is inside this socket's message callback
   */
  public receiving: boolean

  /**
   * Set while a send of the queue is due at the end of this turn
   */
  private scheduled: boolean

  /**
   * Sends the queue inside a cork
   */
  private readonly sender: () => void

  /**
   * Starts empty
   * @param socket the native socket
   * @param limit most bytes allowed to wait
   * @param events backed up and cleared hooks
   * @param closeTimeout close wait in ms
   */
  public constructor(
    socket: ServerWebSocket<WebSocketState>,
    limit: number,
    events: OutboxEvents,
    closeTimeout: number = WebSocketOutbox.defaultCloseTimeout,
  ) {
    this.socket = socket
    this.limit = limit
    this.events = events
    this.queue = []
    this.head = 0
    this.queuedBytes = 0
    this.written = 0
    this.backed = false
    this.closing = false
    this.closeTimeout = closeTimeout
    this.timer = null
    this.receiving = false
    this.scheduled = false
    this.sender = (): void => {
      this.sendQueued()
    }
  }

  /**
   * Sends everything held this turn, one corked batch per socket
   */
  public static release(): void {
    const waiting = WebSocketOutbox.waiting
    if (waiting.length === 0) return
    WebSocketOutbox.waiting = []

    let index = 0
    try {
      while (index < waiting.length) {
        const outbox = waiting[index]
        index += 1
        if (outbox === undefined) continue
        outbox.scheduled = false
        outbox.flush()
      }
    } finally {
      for (; index < waiting.length; index++) {
        const outbox = waiting[index]
        if (outbox === undefined) continue
        outbox.scheduled = false
        outbox.schedule()
      }
    }
  }

  /**
   * Runs the release due at the end of this turn
   */
  private static readonly later = (): void => {
    WebSocketOutbox.booked = false
    WebSocketOutbox.release()
  }

  /**
   * Bytes waiting to go to Bun
   */
  public get pendingBytes(): number {
    return this.queuedBytes
  }

  /**
   * Bytes Bun has taken since the socket opened
   */
  public get writtenBytes(): number {
    return this.written
  }

  /**
   * send for binary, only making a message object when it has to queue
   * @param bytes what to send
   */
  public sendBinary(bytes: Uint8Array): SendResult {
    if (this.closing || this.socket.readyState !== 1) return 'closed'
    if (!this.receiving || this.backed || this.head < this.queue.length) {
      return this.hold({ kind: 'binary', bytes: bytes.slice() })
    }

    const status = this.socket.sendBinary(bytes)
    if (status > 0 || (status === 0 && bytes.length === 0)) {
      this.written += bytes.length
      return 'sent'
    }

    this.backUp()
    if (status < 0) this.written += bytes.length
    return status < 0
      ? 'sent'
      : this.enqueue({ kind: 'binary', bytes: bytes.slice() })
  }

  /**
   * Sends now if Bun has room, otherwise queues behind what's already waiting
   * @param message what to send
   */
  public send(message: OutgoingMessage): SendResult {
    if (this.closing || this.socket.readyState !== 1) return 'closed'
    if (message.kind === 'close') {
      return this.close(message.code, message.reason)
    }

    if (!this.receiving || this.backed || this.head < this.queue.length) {
      return this.hold(message)
    }

    const status = this.attempt(message)
    if (status === 'sent') return 'sent'
    if (status === 'taken') {
      this.backUp()
      return 'sent'
    }

    this.backUp()
    return this.enqueue(message)
  }

  /**
   * Sends what's queued in one corked batch, unless Bun is pushing back
   */
  private flush(): void {
    if (this.backed || this.head >= this.queue.length) return
    if (this.socket.readyState !== 1) return

    this.socket.cork(this.sender)
  }

  /**
   * Closes after the queue drains
   * @param code close status
   * @param reason close reason
   */
  public close(code: number, reason: string): SendResult {
    if (this.closing || this.socket.readyState !== 1) return 'closed'
    this.closing = true

    if (this.backed || this.head < this.queue.length) {
      this.queue.push({ kind: 'close', code, reason })
      this.timer = setTimeout((): void => {
        this.timer = null
        this.socket.terminate()
      }, this.closeTimeout)
      this.timer.unref()
      this.schedule()
      return 'queued'
    }

    this.socket.close(code, reason)
    return 'sent'
  }

  /**
   * Stops waiting on a queued close
   */
  public disarm(): void {
    if (this.timer === null) return

    clearTimeout(this.timer)
    this.timer = null
  }

  /**
   * Bun has room again, so send what's waiting until it pushes back
   */
  public drain(): void {
    this.backed = false
    this.sendQueued()
  }

  /**
   * Drains the queue while Bun takes more
   */
  private sendQueued(): void {
    const queue = this.queue
    while (this.head < queue.length) {
      const message = queue[this.head]
      if (message === undefined) break
      const status = this.attempt(message)
      if (status === 'refused') {
        this.backUp()
        return
      }

      this.head += 1
      this.queuedBytes -= WebSocketOutbox.sizeOf(message)
      if (status === 'taken') {
        this.backUp()
        return
      }
    }

    this.queue = []
    this.head = 0
    this.queuedBytes = 0
    this.events.cleared()
  }

  /**
   * Queues a message to go out with the rest of this turn's sends
   * @param message what to send
   */
  private hold(message: OutgoingMessage): SendResult {
    const result = this.enqueue(message)
    if (result === 'queued') this.schedule()

    return result
  }

  /**
   * Schedules one send of the queue for the end of this turn
   */
  private schedule(): void {
    if (this.scheduled || this.backed) return
    this.scheduled = true
    WebSocketOutbox.waiting.push(this)

    if (WebSocketOutbox.booked) return
    WebSocketOutbox.booked = true
    queueMicrotask(WebSocketOutbox.later)
  }

  /**
   * Hands one message to Bun, taken means accepted but over the limit, refused means dropped
   * @param message what to send
   */
  private attempt(message: OutgoingMessage): 'sent' | 'taken' | 'refused' {
    const socket = this.socket
    let status: number

    switch (message.kind) {
      case 'binary':
        status = socket.sendBinary(message.bytes)
        break
      case 'text':
        status = socket.sendText(message.text)
        break
      case 'ping':
        status = socket.ping(message.bytes)
        break
      case 'pong':
        status = socket.pong(message.bytes)
        break
      case 'close':
        this.disarm()
        socket.close(message.code, message.reason)
        return 'sent'
    }

    if (status > 0 || (status === 0 && WebSocketOutbox.sizeOf(message) === 0)) {
      this.written += WebSocketOutbox.sizeOf(message)
      return 'sent'
    }

    if (status < 0) this.written += WebSocketOutbox.sizeOf(message)
    return status < 0 ? 'taken' : 'refused'
  }

  /**
   * Queues a message if there's room
   * @param message what to queue
   */
  private enqueue(message: OutgoingMessage): SendResult {
    const size = WebSocketOutbox.sizeOf(message)
    if (this.queuedBytes + size > this.limit) return 'full'

    this.queue.push(message)
    this.queuedBytes += size
    return 'queued'
  }

  /**
   * Notes that Bun pushed back and says so once
   */
  private backUp(): void {
    if (this.backed) return
    this.backed = true

    this.events.blocked()
  }

  /**
   * Bytes a message holds, roughly for text
   * @param message the message
   */
  private static sizeOf(message: OutgoingMessage): number {
    switch (message.kind) {
      case 'text':
        return message.text.length
      case 'close':
        return message.reason.length
      default:
        return message.bytes.length
    }
  }
}
