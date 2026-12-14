import { ByteBuf } from '../../../buffer/index.ts'
import type {
  Outbound,
  OutboundEvents,
  OutboundLimits,
} from '../../../channel/outbound/index.ts'
import { QueueFullError } from '../../../channel/outbound/error/index.ts'
import { DatagramPacket } from '../../../datagram/packet/index.ts'
import { BinaryWebSocketFrame } from '../../../codec/websocket/frame/binary/index.ts'
import { ContinuationWebSocketFrame } from '../../../codec/websocket/frame/continuation/index.ts'
import { WebSocketFrame } from '../../../codec/websocket/frame/base/index.ts'
import { PingWebSocketFrame } from '../../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../../codec/websocket/frame/pong/index.ts'
import { TextWebSocketFrame } from '../../../codec/websocket/frame/text/index.ts'
import { RingQueue } from '../../../queue/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import { TokenBucket } from '../bucket/index.ts'

/**
 * A write waiting for its turn
 */
type Held = {
  /**
   * What to send
   */
  readonly message: unknown

  /**
   * Raw bytes taken from the rate bucket
   */
  readonly size: number

  /**
   * Pending bytes accounted toward heldBytes, at least 1
   */
  readonly accounted: number

  /**
   * Release time from performance.now()
   */
  readonly due: number
}

/**
 * Hears about a held write that failed to go out
 */
export type ShapingFailure = (error: unknown) => void

/**
 * Outbound side that holds writes back to a byte rate, counting them as queued
 * @class
 */
export class ShapedOutbound implements Outbound {
  /**
   * Bucket that never makes anything wait
   */
  private static readonly unlimited: TokenBucket = new TokenBucket(0)

  /**
   * Where writes go once their turn comes
   */
  private readonly inner: Outbound

  /**
   * Water marks and cap the held writes count towards
   */
  private readonly limits: OutboundLimits

  /**
   * Who hears about writability and a full queue
   */
  private readonly events: OutboundEvents

  /**
   * Longest a write waits in milliseconds
   */
  private readonly maxDelay: number

  /**
   * Hears about held writes the inner side refused
   */
  private readonly failure: ShapingFailure

  /**
   * Sends held writes that are due
   */
  private readonly expire: () => void

  /**
   * Rate the writes are held to
   */
  private bucket: TokenBucket

  /**
   * Writes waiting, oldest first
   */
  private readonly held: RingQueue<Held>

  /**
   * Accounted bytes waiting in held
   */
  private heldBytes: number

  /**
   * Raw token bucket bytes held for refund on failure
   */
  private heldTokens: number

  /**
   * Whether held writes leave room under the high water mark
   */
  private writable: boolean

  /**
   * Whether a flush waits on held writes
   */
  private owed: boolean

  /**
   * Timer for the oldest held write, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Settles once nothing is held, or null
   */
  private emptied: PromiseWithResolvers<undefined> | null

  /**
   * @param inner where writes go once their turn comes
   * @param limits water marks and cap
   * @param events who hears about writability and a full queue
   * @param bucket rate the writes are held to
   * @param maxDelay longest a write waits in milliseconds
   * @param failure hears about held writes that failed to go out
   */
  public constructor(
    inner: Outbound,
    limits: OutboundLimits,
    events: OutboundEvents,
    bucket: TokenBucket,
    maxDelay: number,
    failure: ShapingFailure,
  ) {
    this.inner = inner
    this.limits = limits
    this.events = events
    this.maxDelay = maxDelay
    this.failure = failure
    this.expire = (): void => {
      this.timer = null
      this.release()
    }
    this.bucket = bucket
    this.held = new RingQueue<Held>()
    this.heldBytes = 0
    this.heldTokens = 0
    this.writable = true
    this.owed = false
    this.timer = null
    this.emptied = null
  }

  /**
   * Size of a message as it goes out
   * @param message the message
   */
  public static sizeOf(message: unknown): number {
    if (message instanceof ByteBuf) return message.readableBytes
    if (message instanceof Uint8Array) return message.length
    if (typeof message === 'string') return Buffer.byteLength(message)
    if (message instanceof DatagramPacket) return message.content.readableBytes
    if (message instanceof TextWebSocketFrame && !message.hasContent) {
      const cached = message.textByteLength
      return cached >= 0 ? cached : Buffer.byteLength(message.rawText ?? '')
    }

    if (message instanceof WebSocketFrame) return message.content.readableBytes

    return 0
  }

  /**
   * Whether queued and held bytes sit below the high water mark
   */
  public get isWritable(): boolean {
    return this.writable && this.inner.isWritable
  }

  /**
   * Bytes queued plus bytes held
   */
  public get pendingBytes(): number {
    return this.inner.pendingBytes + this.heldBytes
  }

  /**
   * Bytes the socket has taken so far
   */
  public get writtenBytes(): number {
    return this.inner.writtenBytes
  }

  /**
   * Array that reserved room points into
   */
  public get stagingBuffer(): Uint8Array {
    return this.inner.stagingBuffer
  }

  /**
   * Passes the write on if the rate allows, holds it back otherwise
   * @param message what the head was given
   */
  public write(message: unknown): void {
    const size = ShapedOutbound.sizeOf(message)
    const wait = this.delay(this.bucket.take(size))
    if (wait === 0 && this.held.length === 0) {
      this.inner.write(message)
      return
    }

    this.hold(message, size, wait)
  }

  /**
   * Makes room in staging if the rate allows, or -1
   * @param size bytes wanted
   */
  public reserve(size: number): number {
    if (this.held.length > 0) return -1
    if (this.delay(this.bucket.take(size)) > 0) {
      this.bucket.refund(size)
      return -1
    }

    const offset = this.inner.reserve(size)
    if (offset < 0) this.bucket.refund(size)
    return offset
  }

  /**
   * Queues what was written into reserved room
   * @param unused bytes of the room left over
   */
  public commit(unused = 0): void {
    this.inner.commit(unused)
    this.bucket.refund(unused)
  }

  /**
   * Flushes what's queued now and the held writes once they go out
   */
  public flush(): void {
    if (this.held.length > 0) this.owed = true
    this.inner.flush()
  }

  /**
   * Sends right away what a flush asked for
   */
  public send(): void {
    this.inner.send()
  }

  /**
   * Carries on after the socket emptied
   */
  public drain(): void {
    this.inner.drain()
  }

  /**
   * Settles once the held writes and everything queued are out
   */
  public flushed(): Promise<void> {
    if (this.held.length === 0) return this.inner.flushed()

    this.emptied ??= Promise.withResolvers<undefined>()
    return this.emptied.promise.then((): Promise<void> => this.inner.flushed())
  }

  /**
   * Notes the channel's own read starting or ending
   * @param reading whether it's inside a read
   */
  public reading(reading: boolean): void {
    this.inner.reading(reading)
  }

  /**
   * Drops the held writes and everything queued
   * @param error why it stopped
   */
  public fail(error: Error): void {
    this.cancel()
    const unsent = this.heldTokens
    this.held.clear()
    this.heldBytes = 0
    this.heldTokens = 0
    if (unsent > 0) this.bucket.refund(unsent)
    this.emptied?.reject(error)
    this.emptied = null
    this.inner.fail(error)
  }

  /**
   * Sends every held write now and stops shaping
   */
  public stop(): void {
    this.cancel()
    this.bucket = ShapedOutbound.unlimited
    this.forward(this.held.length)
  }

  /**
   * Queues a write behind the others, failing past the cap
   * @param message what to send
   * @param size bytes it counts for
   * @param wait milliseconds the bucket asked for
   */
  private hold(message: unknown, size: number, wait: number): void {
    const accounted = size > 0 ? size : 1
    if (this.pendingBytes + accounted > this.limits.maxPendingBytes) {
      if (size > 0) this.bucket.refund(size)
      this.events.failed(new QueueFullError())
      return
    }

    const safe = ShapedOutbound.detach(message)
    const last = this.held.at(-1)
    const due = Math.max(performance.now() + wait, last?.due ?? 0)
    this.held.push({ message: safe, size, accounted, due })
    this.heldBytes += accounted
    this.heldTokens += size
    if (this.writable && this.pendingBytes > this.limits.highWaterMark) {
      this.writable = false
      this.events.writability(false)
    }

    this.timer ??= setTimeout(this.expire, wait)
  }

  /**
   * Copies or detaches pooled and borrowed buffers held past the current read
   * @param message outbound message being held
   */
  private static detach(message: unknown): unknown {
    if (message instanceof ByteBuf) {
      return message.sharesBacking ? message.copy() : message.detach()
    }

    if (message instanceof DatagramPacket) {
      if (!message.content.pooled && !message.content.sharesBacking) {
        return message
      }

      return new DatagramPacket(
        message.content.copy(),
        message.recipient,
        message.sender,
      )
    }

    if (message instanceof TextWebSocketFrame) {
      return new TextWebSocketFrame(message.text(), message.finalFragment)
    }

    if (message instanceof BinaryWebSocketFrame) {
      if (!message.content.pooled && !message.content.sharesBacking) {
        return message
      }

      return new BinaryWebSocketFrame(
        message.content.copy(),
        message.finalFragment,
      )
    }

    if (message instanceof WebSocketFrame && message.hasContent) {
      if (message.content.pooled || message.content.sharesBacking) {
        const copied = message.content.copy()
        if (message instanceof ContinuationWebSocketFrame) {
          return new ContinuationWebSocketFrame(copied, message.finalFragment)
        }

        if (message instanceof PingWebSocketFrame) {
          return new PingWebSocketFrame(copied)
        }

        if (message instanceof PongWebSocketFrame) {
          return new PongWebSocketFrame(copied)
        }
      }

      message.content.detach()
    }

    return message
  }

  /**
   * Sends every held write that's due and waits for the next
   */
  private release(): void {
    const now = performance.now() + 1
    const held = this.held

    let count = 0
    while (count < held.length && (held.at(count)?.due ?? 0) <= now) count += 1

    const next = held.at(count)
    if (next !== undefined) {
      this.timer = setTimeout(this.expire, Math.max(1, next.due - now))
    }

    this.forward(count)
  }

  /**
   * Passes the oldest held writes on, then one flush if one was owed
   * @param count how many to send
   */
  private forward(count: number): void {
    const owed = this.owed
    if (count >= this.held.length) this.owed = false

    let forwarded = 0
    for (let index = 0; index < count; index++) {
      const entry = this.held.shift()
      if (entry === undefined) break

      this.heldBytes -= entry.accounted
      this.heldTokens -= entry.size
      this.pass(entry.message)
      forwarded += 1
    }

    if (owed && forwarded > 0) this.inner.flush()

    const empty = this.held.length === 0
    const low = this.pendingBytes < this.limits.lowWaterMark
    if (!this.writable && (empty || low)) {
      this.writable = true
      this.events.writability(true)
    }

    if (!empty) return

    this.emptied?.resolve(undefined)
    this.emptied = null
  }

  /**
   * Hands one held write to the inner side
   * @param message what to send
   */
  private pass(message: unknown): void {
    try {
      this.inner.write(message)
    } catch (error) {
      this.failure(error)
    }
  }

  /**
   * Stops the timer
   */
  private cancel(): void {
    if (this.timer === null) return

    clearTimeout(this.timer)
    this.timer = null
  }

  /**
   * Caps a wait
   * @param wait milliseconds asked for
   */
  private delay(wait: number): number {
    return wait <= 0 ? 0 : Math.min(Math.ceil(wait), this.maxDelay)
  }
}
