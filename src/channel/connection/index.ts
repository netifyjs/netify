import { RuntimeBytesHelper } from '../../runtime/bytes/index.ts'
import { ByteBuf } from '../../buffer/bytes/index.ts'
import { ByteBufPool } from '../../buffer/pool/index.ts'
import { ConsoleLogger, type Logger } from '../../logger/index.ts'
import { AttributeMap } from '../attribute/index.ts'
import { FlushScheduler } from '../flush/index.ts'
import type { Outbound } from '../outbound/contract/index.ts'
import type { OutboundEvents } from '../outbound/events/index.ts'
import type { OutboundLimits } from '../outbound/limits/index.ts'
import { StreamOutbound } from '../outbound/stream/index.ts'
import { HeadHandler } from '../pipeline/head/index.ts'
import { Pipeline } from '../pipeline/index.ts'
import { RingQueue } from '../../buffer/queue/index.ts'
import type { ChannelSetup } from '../setup/index.ts'
import type { CloseCause } from '../../inspection/closed/index.ts'
import { News } from '../../news/index.ts'
import type { Transport } from '../transport/contract/index.ts'
import type { OutboundFactory } from '../outbound/factory/index.ts'

/**
 * Knobs for one connection
 */
export type ChannelOptions = {
  /**
   * Swap in pino or similar, the console is used otherwise
   */
  readonly logger?: Logger

  /**
   * Queued bytes at which the channel stops being writable, 64 KiB by default
   */
  readonly highWaterMark?: number

  /**
   * Has to drop below this to become writable again, 32 KiB by default
   */
  readonly lowWaterMark?: number

  /**
   * Queued outbound bytes that get a slow reader cut off, 4 MiB by default
   */
  readonly maxPendingBytes?: number

  /**
   * Milliseconds flushed writes wait to go out together, off by default
   */
  readonly flushDelay?: number

  /**
   * Inbound bytes held while reads are paused on a socket that can't stop, 1 MiB by default
   */
  readonly maxBacklogBytes?: number

  /**
   * Milliseconds a close waits for queued bytes to go out, 5 seconds by default
   */
  readonly closeTimeout?: number

  /**
   * Builds the outbound side, a stream buffer by default
   */
  readonly outbound?: OutboundFactory

  /**
   * Stops reading while writes are backed up, off by default
   */
  readonly pauseWhenUnwritable?: boolean
}

/**
 * Wraps a channel's outbound side in another one
 */
export type OutboundDecorator<T extends Outbound = Outbound> = (
  inner: Outbound,
  limits: OutboundLimits,
  events: OutboundEvents,
) => T

/**
 * A read held back while reads are paused
 */
type Held = {
  /**
   * What came in
   */
  readonly message: unknown

  /**
   * Bytes it counts for
   */
  readonly size: number

  /**
   * Picks up an earlier read where it stopped, or null
   */
  readonly resume: (() => void) | null
}

/**
 * One connection, with its own pipeline
 * @class
 */
export class Channel {
  /**
   * Default high water mark of 64 KiB
   */
  public static readonly defaultHighWaterMark: number = 64 * 1024

  /**
   * Default low water mark of 32 KiB
   */
  public static readonly defaultLowWaterMark: number = 32 * 1024

  /**
   * Default cap of 4 MiB on bytes waiting to go out
   */
  public static readonly defaultMaxPendingBytes: number = 4 * 1024 * 1024

  /**
   * Default cap of 1 MiB on held reads
   */
  public static readonly defaultMaxBacklogBytes: number = 1024 * 1024

  /**
   * Default of 5 seconds to finish a close
   */
  public static readonly defaultCloseTimeout: number = 5000

  /**
   * Limits for channels that keep the defaults
   */
  private static readonly defaultLimits: OutboundLimits = {
    highWaterMark: Channel.defaultHighWaterMark,
    lowWaterMark: Channel.defaultLowWaterMark,
    maxPendingBytes: Channel.defaultMaxPendingBytes,
    flushDelay: 0,
  }

  /**
   * Next id handed out
   */
  private static nextId = 1

  /**
   * Resume that does nothing, for a read that only completes
   */
  private static readonly idle: () => void = (): void => undefined

  /**
   * Discard pool used by reusable inbound byte wrappers
   */
  private static readonly inboundPool: ByteBufPool = new ByteBufPool(0)

  /**
   * Shared console logger used if no logger is supplied
   */
  private static readonly defaultLogger: Logger = new ConsoleLogger()

  /**
   * Shared resolved promise returned for already closed channels
   */
  private static readonly resolvedClosed: Promise<void> = Promise.resolve()

  /**
   * Unique within the process, handy in logs
   */
  public readonly id: number

  /**
   * The handlers
   */
  public readonly pipeline: Pipeline

  /**
   * Per-connection state handlers share
   */
  public readonly attributes: AttributeMap

  /**
   * Socket underneath
   */
  private readonly transport: Transport

  /**
   * Water marks, cap and delay the outbound side keeps to
   */
  private readonly limits: OutboundLimits

  /**
   * How the outbound side reports writability and failures
   */
  private readonly events: OutboundEvents

  /**
   * Where outgoing bytes wait
   */
  private outbound: Outbound

  /**
   * Resolves closed once requested, or null
   */
  private closing: PromiseWithResolvers<undefined> | null

  /**
   * Inbound bytes held while paused, at most
   */
  private readonly maxBacklogBytes: number

  /**
   * Milliseconds a close waits for queued bytes
   */
  private readonly closeTimeout: number

  /**
   * Reads held back while paused, or null
   */
  private backlog: RingQueue<Held> | null

  /**
   * Bytes held back
   */
  private backlogBytes: number

  /**
   * People waiting on writable(), or null
   */
  private writableWaiters: PromiseWithResolvers<undefined>[] | null

  /**
   * Bytes read so far
   */
  private received: number

  /**
   * How many pauseReads calls are still open
   */
  private pauses: number

  /**
   * Whether transport.pause() has been called for an active pause
   */
  private transportPaused: boolean

  /**
   * Whether a read is being handled right now
   */
  private reading: boolean

  /**
   * Whether the backlog drain loop is running right now
   */
  private releasing: boolean

  /**
   * Whether channelActive fired and channelInactive hasn't
   */
  private active: boolean

  /**
   * Whether a close was asked for
   */
  private shutting: boolean

  /**
   * Whether the channel is closed for good
   */
  private finished: boolean

  /**
   * Writability the pipeline last heard about
   */
  private reported: boolean

  /**
   * Whether a writability notification microtask is already queued
   */
  private writabilityQueued: boolean

  /**
   * Bound callback delivering queued writability changes, or null
   */
  private writabilityCallback: (() => void) | null

  /**
   * Whether reads are paused for backed up writes
   */
  private choked: boolean

  /**
   * Reused wrapper for raw inbound socket bytes, or null
   */
  private inbound: ByteBuf | null

  /**
   * Single callback queued to run after the active read finishes, or null
   */
  private readEnd: (() => void) | null

  /**
   * Extra callbacks queued to run once the active read finishes, or null
   */
  private readEnds: (() => void)[] | null

  /**
   * @param transport socket underneath
   * @param options limits, logger and outbound side
   */
  public constructor(transport: Transport, options: ChannelOptions = {}) {
    const logger = options.logger ?? Channel.defaultLogger
    const build = options.outbound ?? StreamOutbound.of

    this.id = Channel.nextId++
    this.transport = transport
    this.attributes = new AttributeMap()
    this.closing = null
    this.maxBacklogBytes =
      options.maxBacklogBytes ?? Channel.defaultMaxBacklogBytes
    this.closeTimeout = options.closeTimeout ?? Channel.defaultCloseTimeout
    this.backlog = null
    this.backlogBytes = 0
    this.writableWaiters = null
    this.received = 0
    this.pauses = 0
    this.transportPaused = false
    this.reading = false
    this.releasing = false
    this.active = false
    this.shutting = false
    this.finished = false
    this.reported = true
    this.writabilityQueued = false
    this.writabilityCallback = null
    this.choked = false
    this.inbound = null
    this.readEnd = null
    this.readEnds = null
    this.limits = Channel.limitsOf(options)
    this.events = {
      writability:
        options.pauseWhenUnwritable === true
          ? (): void => {
              this.throttle()
              this.writabilityChanged()
            }
          : (): void => {
              this.writabilityChanged()
            },
      failed: (error: Error): void => {
        this.writeFailed(error)
      },
    }
    this.outbound = build(transport, this.limits, this.events)

    const head = new HeadHandler(this, (): void => {
      this.shutdown()
    })
    this.pipeline = new Pipeline(this, head, logger)
  }

  /**
   * Outbound limits for a set of options
   * @param options what the channel was given
   */
  private static limitsOf(options: ChannelOptions): OutboundLimits {
    if (
      options.highWaterMark === undefined &&
      options.lowWaterMark === undefined &&
      options.maxPendingBytes === undefined &&
      options.flushDelay === undefined
    ) {
      return Channel.defaultLimits
    }

    return {
      highWaterMark: options.highWaterMark ?? Channel.defaultHighWaterMark,
      lowWaterMark: options.lowWaterMark ?? Channel.defaultLowWaterMark,
      maxPendingBytes:
        options.maxPendingBytes ?? Channel.defaultMaxPendingBytes,
      flushDelay: options.flushDelay ?? 0,
    }
  }

  /**
   * Settles once the channel is closed and channelInactive ran
   */
  public get closed(): Promise<void> {
    if (this.finished && this.closing === null) return Channel.resolvedClosed

    this.closing ??= Promise.withResolvers<undefined>()
    return this.closing.promise
  }

  /**
   * Whether the channel hasn't started closing yet
   */
  public get isOpen(): boolean {
    return !this.shutting && !this.finished
  }

  /**
   * Whether the channel has finished closing
   */
  public get isClosed(): boolean {
    return this.finished
  }

  /**
   * Whether channelActive fired and the channel isn't closed yet
   */
  public get isActive(): boolean {
    return this.active
  }

  /**
   * False while queued bytes sit above the high water mark
   */
  public get isWritable(): boolean {
    return this.outbound.isWritable
  }

  /**
   * Whether a read is running on this channel right now
   */
  public get isReading(): boolean {
    return this.reading
  }

  /**
   * Runs a callback right after the current read finishes flushing
   * @param callback what to run after outbound reading ends
   */
  public afterRead(callback: () => void): void {
    if (this.readEnds === null) {
      const first = this.readEnd
      if (first === null) {
        this.readEnd = callback
        return
      }

      this.readEnd = null
      this.readEnds = [first, callback]
      return
    }

    this.readEnds.push(callback)
  }

  /**
   * Active outbound implementation, including any decorator
   */
  protected get outboundSink(): Outbound {
    return this.outbound
  }

  /**
   * Whether reads are paused
   */
  public get isReadPaused(): boolean {
    return this.pauses > 0
  }

  /**
   * Fresh read-pause check across a pipeline dispatch
   */
  protected hasPaused(): boolean {
    return this.pauses > 0
  }

  /**
   * Bytes read so far
   */
  public get bytesRead(): number {
    return this.received
  }

  /**
   * Bytes the socket has taken so far
   */
  public get bytesWritten(): number {
    return this.outbound.writtenBytes
  }

  /**
   * Bytes waiting to go out
   */
  public get pendingBytes(): number {
    return this.outbound.pendingBytes
  }

  /**
   * Peer IP
   */
  public get remoteAddress(): string {
    return this.transport.remoteAddress
  }

  /**
   * Peer port
   */
  public get remotePort(): number {
    return this.transport.remotePort
  }

  /**
   * Connection thread that holds the socket, or null
   */
  public get thread(): number | null {
    return this.transport.thread ?? null
  }

  /**
   * Array that reserved room points into
   */
  public get stagingBuffer(): Uint8Array {
    return this.outbound.stagingBuffer
  }

  /**
   * Builds the pipeline and fires channelActive
   * @param setup builds the pipeline, or null
   */
  public activate(setup: ChannelSetup | null = null): void {
    if (this.active || this.finished) return

    try {
      setup?.(this)
    } catch (error) {
      this.pipeline.fireExceptionCaught(error)
      void this.close()
      return
    }

    if (this.shutting) return

    this.active = true
    this.greet()
    this.pipeline.fireChannelActive()
  }

  /**
   * Writes from the app end of the pipeline
   * @param message what to send
   */
  public write(message: unknown): void {
    if (this.pipeline.writesToSocket) this.queueOutbound(message)
    else this.pipeline.write(message)
  }

  /**
   * Asks for everything written so far to go out
   */
  public flush(): void {
    if (this.pipeline.flushesToSocket) this.outbound.flush()
    else this.pipeline.flush()
  }

  /**
   * Writes and flushes
   * @param message what to send
   */
  public writeAndFlush(message: unknown): void {
    if (this.pipeline.writesToSocket) this.queueOutbound(message)
    else this.pipeline.write(message)

    if (this.pipeline.flushesToSocket) this.outbound.flush()
    else this.pipeline.flush()
  }

  /**
   * Queues a message straight onto the outbound side, forwarding errors to the pipeline
   * @param message what to send
   */
  public queueOutbound(message: unknown): void {
    try {
      this.outbound.write(message)
    } catch (error) {
      this.pipeline.fireExceptionCaught(error)
    }
  }

  /**
   * Flushes the outbound side directly
   */
  public flushDirect(): void {
    this.outbound.flush()
  }

  /**
   * Sends any queued outbound bytes straight to the socket
   */
  public flushNow(): void {
    if (this.finished) return

    this.outbound.flush()
    this.outbound.send()
  }

  /**
   * Sends bytes that are already encoded straight to the socket end and flushes
   * @param bytes whole frames, never changed afterwards
   */
  public send(bytes: Uint8Array | ByteBuf): void {
    if (this.finished) return

    try {
      this.outbound.write(bytes)
    } catch (error) {
      this.pipeline.fireExceptionCaught(error)
      return
    }

    this.outbound.flush()
  }

  /**
   * Sends immutable bytes encoded once straight to the socket without staging
   * @param bytes whole frames, never changed afterwards
   */
  public sendShared(bytes: Uint8Array): void {
    if (this.finished) return

    const outbound = this.outbound
    if (outbound.writeShared === undefined) {
      this.send(bytes)
      return
    }

    try {
      outbound.writeShared(bytes)
    } catch (error) {
      this.pipeline.fireExceptionCaught(error)
      return
    }

    outbound.flush()
  }

  /**
   * Settles once everything written so far is on the socket
   */
  public flushed(): Promise<void> {
    return this.outbound.flushed()
  }

  /**
   * Settles once the channel is below its high water mark
   */
  public writable(): Promise<void> {
    if (this.finished) return Promise.reject(new Error('Channel is closed'))
    if (this.outbound.isWritable) return Promise.resolve()

    const waiter = Promise.withResolvers<undefined>()
    this.writableWaiters ??= []
    this.writableWaiters.push(waiter)
    return waiter.promise
  }

  /**
   * Closes through the pipeline and settles once the channel is closed
   */
  public close(): Promise<void> {
    return this.pipeline.close()
  }

  /**
   * Drops anything queued and ends the socket now
   */
  public abort(): Promise<void> {
    if (this.isOpen) this.announce('server')

    this.hangUp()
    return this.closed
  }

  /**
   * Makes room to encode into directly and says where it starts, or -1
   * @param size bytes wanted
   */
  public reserve(size: number): number {
    return this.outbound.reserve(size)
  }

  /**
   * Queues what was encoded into reserved room
   * @param unused bytes of the room left over
   */
  public commit(unused = 0): void {
    this.outbound.commit(unused)
  }

  /**
   * Hands a borrowed byte range straight to the outbound queue
   * @param source array the bytes live in
   * @param start where they begin
   * @param length how many there are
   */
  public queueBorrowedRange(
    source: Uint8Array,
    start: number,
    length: number,
  ): void {
    const outbound = this.outbound
    if (outbound.writeBorrowedRange !== undefined) {
      outbound.writeBorrowedRange(source, start, length)
      return
    }

    this.queueOutbound(RuntimeBytesHelper.copyOf(source, start, start + length))
  }

  /**
   * Wraps the outbound side in another one, like a write shaper
   * @param decorator builds the wrapper around what's there now
   */
  public decorate<T extends Outbound>(decorator: OutboundDecorator<T>): T {
    const outbound = decorator(this.outbound, this.limits, this.events)

    this.outbound = outbound
    return outbound
  }

  /**
   * Holds reads back, counted against resumeReads
   */
  public pauseReads(): void {
    this.pauses += 1
  }

  /**
   * Undoes one pauseReads, handing over held reads once none are left
   */
  public resumeReads(): void {
    if (this.pauses === 0) return

    this.pauses -= 1
    if (this.pauses > 0 || this.finished) return

    this.release()
    if (this.transportPaused) this.resumeTransport()
  }

  /**
   * Resumes the underlying transport if it was paused and no pause or read remains active
   */
  private resumeTransport(): void {
    if (
      !this.transportPaused ||
      this.pauses > 0 ||
      this.finished ||
      this.reading ||
      this.releasing
    ) {
      return
    }

    this.transportPaused = false
    this.transport.resume()
  }

  /**
   * Runs the rest of a read that stopped for a pause before any read held since
   * @param resume carries the read on
   */
  public deferRead(resume: () => void): void {
    if (this.finished) return

    this.backlog ??= new RingQueue<Held>()
    this.backlog.unshift({ message: null, size: 0, resume })
    if (this.pauses === 0 && !this.reading) this.release()
  }

  /**
   * Hands bytes from a stream socket to the pipeline
   * @param bytes what arrived
   */
  public receiveBytes(bytes: Uint8Array): void {
    if (this.finished) return

    const size = bytes.length
    this.received += size
    if (this.pauses > 0 || this.reading) {
      this.hold(ByteBuf.wrap(bytes), size)
      return
    }

    const buffer = this.inbound ?? ByteBuf.forPool(Channel.inboundPool)
    this.inbound = null
    ByteBuf.wrapInto(bytes, buffer, ByteBuf.defaultMaxCapacity)

    this.read(buffer, null, true)
    if (
      this.pauses === 0 &&
      buffer.pooled &&
      buffer.release() &&
      !ByteBuf.debugFrames
    ) {
      buffer.clearBacking()
      this.inbound = buffer
    }
  }

  /**
   * Hands one message from the socket to the pipeline
   * @param message what arrived
   * @param size bytes it counts for
   */
  public receive(message: unknown, size: number): void {
    if (this.finished) return

    this.received += size
    if (this.pauses > 0 || this.reading) {
      this.hold(message, size)
      return
    }

    this.read(message, null, true)
  }

  /**
   * Carries on writing after the socket emptied
   */
  public drained(): void {
    this.outbound.drain()
  }

  /**
   * Hands a socket error to the pipeline
   * @param error what the socket reported
   */
  public failed(error: unknown): void {
    if (this.finished) return

    this.pipeline.fireExceptionCaught(error)
  }

  /**
   * Closes after the other end went away without a goodbye
   */
  public lost(): void {
    if (this.isOpen) this.announce('reset')

    this.hangUp()
  }

  /**
   * Notes that the socket closed
   * @param code WebSocket close code, or null
   */
  public ended(code: number | null = null): void {
    if (this.isOpen) this.announce('peer', code)

    this.finish()
  }

  /**
   * Tells whoever watches that it's open
   */
  protected greet(): void {
    News.shared.opened(this)
  }

  /**
   * Tells whoever watches that it's ending
   * @param cause who ended it, or what did
   * @param code WebSocket close code, or null
   */
  protected announce(cause: CloseCause, code: number | null = null): void {
    News.shared.closed(this, cause, code)
  }

  /**
   * Hands one message to the pipeline and leaves read complete for completeRead
   * @param message what arrived
   * @param size bytes it counts for
   */
  protected receivePart(message: unknown, size: number): void {
    if (this.finished) return

    this.received += size
    if (this.pauses > 0 || this.reading) {
      this.hold(message, size)
      return
    }

    this.read(message, null, false)
  }

  /**
   * Fires read complete for messages receivePart handed over
   */
  protected completeRead(): void {
    if (this.finished || this.reading) return

    this.read(null, Channel.idle, true)
  }

  /**
   * Runs one read through the pipeline
   * @param message what arrived
   * @param resume carries an earlier read on instead, or null
   * @param complete whether read complete follows
   */
  private read(
    message: unknown,
    resume: (() => void) | null,
    complete: boolean,
  ): void {
    const outbound = this.outbound

    this.reading = true
    FlushScheduler.shared.enter()
    outbound.reading(true)
    try {
      if (resume === null) this.pipeline.fireChannelRead(message)
      else resume()
      if (complete && !this.finished) this.pipeline.fireChannelReadComplete()
    } finally {
      outbound.reading(false)
      FlushScheduler.shared.leave()
      this.reading = false
      if (
        this.readEnd !== null ||
        (this.readEnds !== null && this.readEnds.length > 0)
      ) {
        this.runReadEnds()
      }
    }

    if (this.backlog !== null && !this.releasing && this.pauses === 0) {
      this.release()
    }

    if (this.transportPaused) this.resumeTransport()
  }

  /**
   * Runs and clears callbacks registered during the read that just ended
   */
  private runReadEnds(): void {
    const single = this.readEnd
    if (single !== null) {
      this.readEnd = null
      try {
        single()
      } catch (error) {
        this.pipeline.fireExceptionCaught(error)
      }
    }

    const callbacks = this.readEnds
    if (callbacks === null || callbacks.length === 0) return

    this.readEnds = null
    for (const callback of callbacks) {
      try {
        callback()
      } catch (error) {
        this.pipeline.fireExceptionCaught(error)
      }
    }
  }

  /**
   * Keeps a read back for later, overflowing if too much piles up
   * @param message what arrived
   * @param size bytes it counts for
   */
  private hold(message: unknown, size: number): void {
    if (this.pauses > 0 && !this.transportPaused) {
      this.transportPaused = true
      this.transport.pause()
    }

    const accounted = size > 0 ? size : 1
    if (this.backlogBytes + accounted > this.maxBacklogBytes) {
      this.overflow()
      return
    }

    this.backlog ??= new RingQueue<Held>()
    this.backlog.push({ message, size: accounted, resume: null })
    this.backlogBytes += accounted
  }

  /**
   * Deals with a read the backlog has no room for, hanging up by default
   */
  protected overflow(): void {
    this.pipeline.fireExceptionCaught(new Error('Read backlog is full'))
    this.cutOff()
  }

  /**
   * Hands held reads to the pipeline while it isn't paused
   */
  private release(): void {
    const backlog = this.backlog
    if (this.releasing || backlog === null) return

    this.releasing = true
    try {
      while (
        !backlog.isEmpty &&
        this.pauses === 0 &&
        !this.reading &&
        !this.finished
      ) {
        const held = backlog.shift()
        if (held === undefined) continue

        this.backlogBytes -= held.size
        this.read(held.message, held.resume, true)
      }
    } finally {
      this.releasing = false
      if (this.backlog === backlog && backlog.isEmpty) this.backlog = null
    }
  }

  /**
   * Pauses reads while writes are backed up and resumes them once they drain
   */
  private throttle(): void {
    const choked = !this.outbound.isWritable
    if (choked === this.choked) return

    this.choked = choked
    if (choked) {
      this.pauseReads()
      return
    }

    queueMicrotask((): void => {
      this.resumeReads()
    })
  }

  /**
   * Tells the pipeline and anyone waiting that writability changed
   */
  private writabilityChanged(): void {
    if (this.writabilityQueued) return

    this.writabilityQueued = true
    this.writabilityCallback ??= (): void => {
      this.writabilityQueued = false
      if (this.finished) return

      const writable = this.outbound.isWritable
      if (writable !== this.reported) {
        this.reported = writable
        this.pipeline.fireChannelWritabilityChanged()
      }

      if (!writable) return

      const waiters = this.writableWaiters
      if (waiters === null) return

      this.writableWaiters = null
      for (const waiter of waiters) {
        waiter.resolve(undefined)
      }
    }
    queueMicrotask(this.writabilityCallback)
  }

  /**
   * Stops writing after a refused write and cuts the connection
   * @param error what went wrong
   */
  private writeFailed(error: Error): void {
    this.outbound.fail(error)
    queueMicrotask((): void => {
      if (this.finished) return

      this.pipeline.fireExceptionCaught(error)
      if (this.isOpen) this.announce('failure')

      this.cutOff()
    })
  }

  /**
   * Stops reading, sends what's queued, then ends the socket
   */
  private shutdown(): void {
    if (this.shutting || this.finished) return

    this.announce('server')
    this.shutting = true
    if (!this.transportPaused) {
      this.transportPaused = true
      this.transport.pause()
    }

    this.outbound.flush()
    this.outbound.send()
    if (this.outbound.pendingBytes === 0) {
      this.hangUp()
      return
    }

    const timer = setTimeout((): void => {
      this.hangUp()
    }, this.closeTimeout)
    void this.outbound.flushed().then(
      (): void => {
        clearTimeout(timer)
        this.hangUp()
      },
      (): void => {
        clearTimeout(timer)
        this.hangUp()
      },
    )
  }

  /**
   * Ends the socket and closes the channel without waiting
   */
  private hangUp(): void {
    if (this.finished) return

    this.transport.end()
    this.finish()
  }

  /**
   * Cuts the socket off after a fault and closes the channel
   */
  private cutOff(): void {
    if (this.finished) return

    if (this.transport.abort === undefined) this.transport.end()
    else this.transport.abort()
    this.finish()
  }

  /**
   * Closes the channel for good and fires channelInactive
   */
  private finish(): void {
    if (this.finished) return

    const wasActive = this.active
    const error = new Error('Channel is closed')
    this.finished = true
    this.shutting = true
    this.transportPaused = false
    this.active = false
    this.backlog = null
    this.backlogBytes = 0
    this.outbound.fail(error)

    const waiters = this.writableWaiters
    this.writableWaiters = null
    if (waiters !== null) {
      for (const waiter of waiters) waiter.reject(error)
    }

    const { released } = this.transport
    if (released !== null && released !== undefined) {
      this.closing ??= Promise.withResolvers<undefined>()
      void released.then((): void => {
        this.releaseWaiters()
      })
    }

    if (wasActive) this.pipeline.fireChannelInactive()
    if (released === null || released === undefined) this.releaseWaiters()
  }

  /**
   * Tells whoever waited for the channel to close
   */
  private releaseWaiters(): void {
    const { closing } = this
    this.closing = null
    closing?.resolve(undefined)
  }
}
