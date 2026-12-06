import { ByteBuf } from '../buffer/index.ts'
import { AttributeMap } from './attribute/index.ts'
import { OutboundBuffer } from './outbound/index.ts'
import { Pipeline } from './pipeline/index.ts'
import { HeadHandler } from './pipeline/head/index.ts'
import type { ChannelSetup } from './initializer/index.ts'
import { EventQueue } from './queue/index.ts'
import { pending, protect, resolved } from './resolved/index.ts'
import type { Transport } from './transport/index.ts'
import { ConsoleLogger, type Logger } from '../logger/index.ts'
import type { PacketAddress } from '../datagram/packet/index.ts'

export { AttributeKey, AttributeMap } from './attribute/index.ts'
export { HandlerContext } from './context/index.ts'
export {
  DuplexHandlerAdapter,
  InboundHandlerAdapter,
  OutboundHandlerAdapter,
} from './handler/index.ts'
export { ChannelInitializer } from './initializer/index.ts'
export type { ChannelSetup } from './initializer/index.ts'
export { ChannelGroup } from './group/index.ts'
export type {
  ChannelMatcher,
  GroupFailure,
  GroupResult,
} from './group/index.ts'
export type {
  ChannelHandler,
  DuplexHandler,
  InboundHandler,
  LifecycleCallbacks,
  OutboundHandler,
} from './handler/index.ts'
export { OutboundBuffer } from './outbound/index.ts'
export { QueueFullError } from './outbound/error/index.ts'
export type { OutboundOptions } from './outbound/index.ts'
export {
  HeadHandler,
  Pipeline,
  TailHandler,
  WriteTracker,
} from './pipeline/index.ts'
export type { Sink } from './pipeline/index.ts'
export { EventQueue } from './queue/index.ts'
export type { QueueEvents } from './queue/index.ts'
export { pending, resolved } from './resolved/index.ts'
export { ServerChannel } from './server/index.ts'
export { ShutdownEvent } from './shutdown/index.ts'
export { SimpleInboundHandler } from './simple/index.ts'
export type { ServerAddress } from './server/index.ts'
export { SocketTransport } from './transport/index.ts'
export type { Transport } from './transport/index.ts'

/**
 * Per-channel settings, all optional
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
   * Hard cap on queued outbound bytes, writes past it fail, 64 MiB by default
   */
  readonly maxPendingBytes?: number

  /**
   * Milliseconds flushed writes wait to go out together, off by default
   */
  readonly flushDelay?: number
}

/**
 * One connection, with its own pipeline and an event queue that keeps things in order
 * @class
 */
export class Channel {
  /**
   * 64 KiB, used when highWaterMark isn't given
   */
  public static readonly defaultHighWaterMark: number = 64 * 1024

  /**
   * 32 KiB, used when lowWaterMark isn't given
   */
  public static readonly defaultLowWaterMark: number = 32 * 1024

  /**
   * 64 MiB of queued writes before they start failing
   */
  public static readonly defaultMaxPendingBytes: number = 64 * 1024 * 1024

  /**
   * Counter for ids, process-wide
   */
  private static nextId = 1

  /**
   * Unique within this process, handy in logs
   */
  public readonly id: number

  /**
   * Where you add your handlers
   */
  public readonly pipeline: Pipeline

  /**
   * Per-connection state handlers can share, like a session or user id
   */
  public readonly attributes: AttributeMap

  /**
   * Resolves once the socket's gone and channelInactive has finished
   */
  public readonly closed: Promise<void>

  /**
   * TCP, Unix or UDP socket underneath
   */
  private readonly transport: Transport

  /**
   * Holds writes until the socket takes them
   */
  private readonly outbound: OutboundBuffer

  /**
   * Keeps inbound events and executed tasks strictly in order
   */
  private readonly queue: EventQueue

  /**
   * Resolver behind closed
   */
  private readonly closing: PromiseWithResolvers<undefined>

  /**
   * Bound once up front so handleData doesn't make a closure per chunk
   */
  private readonly readBytes: (bytes: Uint8Array) => Promise<void>

  /**
   * Same trick as readBytes, for UDP packets
   */
  private readonly readMessage: (message: unknown) => Promise<void>

  /**
   * Bound once for the read without read complete
   */
  private readonly readOnly: (message: unknown) => Promise<void>

  /**
   * Bound once for the deferred read complete
   */
  private readonly completeRead: () => void

  /**
   * Bound once so the queue can run read complete without a closure
   */
  private readonly fireReadComplete: () => Promise<void>

  /**
   * True while a read complete is waiting for the loop turn to end
   */
  private completing: boolean

  /**
   * Bytes read from the socket so far
   */
  private received: number

  /**
   * True from channelActive until the socket closes
   */
  private active: boolean

  /**
   * Set once on close, nothing new gets in after that
   */
  private finished: boolean

  /**
   * Usually built by a bootstrap, activate has to be called before it's live
   * @param transport socket to drive
   * @param options logger and water marks
   */
  public constructor(transport: Transport, options: ChannelOptions = {}) {
    const logger = options.logger ?? new ConsoleLogger()

    this.id = Channel.nextId++
    this.transport = transport
    this.active = false
    this.finished = false
    this.received = 0
    this.closing = Promise.withResolvers<undefined>()
    this.closed = this.closing.promise
    this.attributes = new AttributeMap()
    this.readBytes = (bytes: Uint8Array): Promise<void> =>
      this.read(ByteBuf.wrap(bytes))
    this.readMessage = (message: unknown): Promise<void> => this.read(message)
    this.readOnly = (message: unknown): Promise<void> =>
      this.pipeline.fireChannelRead(message)
    this.completing = false
    this.fireReadComplete = (): Promise<void> => {
      const outbound = this.outbound
      outbound.completing = true
      try {
        return this.pipeline.fireChannelReadComplete()
      } finally {
        outbound.completing = false
        outbound.settle()
      }
    }
    this.completeRead = (): void => {
      this.completing = false
      if (this.finished) return

      void this.queue.runWith(this.fireReadComplete, undefined)
      this.outbound.bursting = false
      this.outbound.settle()
    }
    this.queue = new EventQueue({
      /**
       * Handlers are behind, so stop reading until they catch up
       */
      onBusy: (): void => {
        transport.pause()
      },
      /**
       * Backlog's cleared, start reading again
       */
      onIdle: (): void => {
        transport.resume()
      },
    })
    this.outbound = new OutboundBuffer(transport, {
      /**
       * Falls back to 64 KiB
       */
      highWaterMark: options.highWaterMark ?? Channel.defaultHighWaterMark,
      /**
       * Falls back to 32 KiB
       */
      lowWaterMark: options.lowWaterMark ?? Channel.defaultLowWaterMark,
      /**
       * Hard cap on queued bytes
       */
      maxPendingBytes:
        options.maxPendingBytes ?? Channel.defaultMaxPendingBytes,
      /**
       * Off unless asked for
       */
      flushDelay: options.flushDelay ?? 0,
      /**
       * Goes through the queue so it lands in order with other events
       */
      onWritabilityChanged: (): void => {
        void this.execute((): Promise<void> =>
          this.pipeline.fireChannelWritabilityChanged(),
        )
      },
      /**
       * No promise to reject, so it ends up in exceptionCaught instead
       */
      onSyncRefused: (error: Error): void => {
        void this.handleError(error)
      },
    })
    this.pipeline = new Pipeline(
      this,
      new HeadHandler({
        /**
         * Copied from the transport
         */
        datagram: transport.datagram,
        /**
         * Into the outbound buffer, not the socket yet
         */
        send: (
          bytes: Uint8Array,
          recipient: PacketAddress | null,
        ): Promise<void> => this.send(bytes, recipient, this.pipeline.syncing),
        /**
         * Tells the tracker first so late writes still get flushed
         */
        flush: (): Promise<void> => {
          this.pipeline.tracker.requestFlush()
          return this.outbound.flush()
        },
        /**
         * Ends the socket and winds the channel down
         */
        close: (): Promise<void> => this.shutdown(),
      }),
      logger,
    )
  }

  /**
   * True once set up and connected, false again after close
   */
  public get isActive(): boolean {
    return this.active
  }

  /**
   * False while too much is queued to write, so hold off until it flips back
   */
  public get isWritable(): boolean {
    return this.outbound.isWritable
  }

  /**
   * Bytes read from the socket since it opened
   */
  public get bytesRead(): number {
    return this.received
  }

  /**
   * Bytes the socket has taken since it opened
   */
  public get bytesWritten(): number {
    return this.outbound.writtenBytes
  }

  /**
   * Bytes still waiting for the socket
   */
  public get pendingBytes(): number {
    return this.outbound.pendingBytes
  }

  /**
   * Peer IP, empty for an unconnected UDP socket
   */
  public get remoteAddress(): string {
    return this.transport.remoteAddress
  }

  /**
   * Peer port, 0 for an unconnected UDP socket
   */
  public get remotePort(): number {
    return this.transport.remotePort
  }

  /**
   * Runs something in line with inbound events, errors go to exceptionCaught
   * @param task work that must not overlap with handlers
   */
  public execute(task: () => void | Promise<void>): Promise<void> {
    return this.queue.run((): void | Promise<void> => this.guard(task))
  }

  /**
   * Runs setup and fires channelActive, all before the first read is let through
   * @param setup adds the handlers, or null if they're already there
   */
  public activate(setup: ChannelSetup | null = null): Promise<void> {
    return this.queue.run(async (): Promise<void> => {
      if (!this.canActivate()) return

      if (setup !== null) await setup(this)
      await this.pipeline.settle()
      if (!this.canActivate()) return

      this.active = true
      await this.pipeline.fireChannelActive()
    })
  }

  /**
   * Goes through every outbound handler but waits for a flush to hit the socket
   * @param message anything your encoders understand
   */
  public write(message: unknown): Promise<void> {
    return this.pipeline.write(message)
  }

  /**
   * Cheaper write for when you won't await it
   * @param message anything your encoders understand
   */
  public writeSync(message: unknown): void {
    this.pipeline.writeSync(message)
  }

  /**
   * Writes and flushes without a promise
   * @param message anything your encoders understand
   */
  public writeAndFlushSync(message: unknown): void {
    this.pipeline.writeAndFlushSync(message)
  }

  /**
   * Sends whatever's been written so far
   */
  public flush(): Promise<void> {
    return this.pipeline.flush()
  }

  /**
   * The one you'll want most of the time
   * @param message anything your encoders understand
   */
  public writeAndFlush(message: unknown): Promise<void> {
    return this.pipeline.writeAndFlush(message)
  }

  /**
   * Fast path for bytes you've already encoded, no handler sees them
   * @param bytes ready for the wire
   */
  public writeEncoded(bytes: Uint8Array | ByteBuf): Promise<void> {
    return this.send(
      bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes,
      null,
      false,
    )
  }

  /**
   * Queues encoded bytes without a flush or a promise
   * @param bytes already encoded, nothing in the pipeline touches them
   */
  public writeEncodedSync(bytes: Uint8Array | ByteBuf): void {
    if (
      bytes instanceof ByteBuf &&
      this.outbound.borrow(
        bytes.array,
        bytes.arrayOffset + bytes.readerIndex,
        bytes.readableBytes,
      )
    ) {
      return
    }

    void this.outbound.add(
      bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes,
      null,
      true,
    )
  }

  /**
   * Sends encoded bytes without a promise
   * @param bytes already encoded, nothing in the pipeline touches them
   */
  public writeAndFlushEncodedSync(bytes: Uint8Array | ByteBuf): void {
    if (
      !(bytes instanceof ByteBuf) ||
      !this.outbound.borrow(
        bytes.array,
        bytes.arrayOffset + bytes.readerIndex,
        bytes.readableBytes,
      )
    ) {
      void this.outbound.add(
        bytes instanceof ByteBuf ? bytes.toUint8Array() : bytes,
        null,
        true,
      )
    }

    void this.outbound.flush()
  }

  /**
   * Sends the queued encoded writes
   */
  public flushEncoded(): void {
    void this.outbound.flush()
  }

  /**
   * writeEncoded plus a flush, what ChannelGroup.broadcast uses
   * @param bytes ready for the wire
   */
  public writeAndFlushEncoded(bytes: Uint8Array | ByteBuf): Promise<void> {
    const promise = this.writeEncoded(bytes)

    void this.flush()
    return promise
  }

  /**
   * Gives outbound handlers a look before the socket is ended
   */
  public close(): Promise<void> {
    return this.pipeline.close()
  }

  /**
   * Bun's data callback lands here, dropped once we're closed
   * @param bytes one chunk straight off the socket
   */
  public handleData(bytes: Uint8Array): Promise<void> {
    if (this.finished) return resolved

    this.received += bytes.length
    return this.queue.runWith(this.readBytes, bytes)
  }

  /**
   * Same as handleData for things that are already messages, like UDP packets
   * @param message passed into the pipeline as it is
   * @param size bytes it took on the wire
   */
  public handleMessage(message: unknown, size = 0): Promise<void> {
    if (this.finished) return resolved

    this.received += size
    return this.queue.runWith(this.readMessage, message)
  }

  /**
   * Reads a message now and fires one read complete after the loop turn
   * @param message passed into the pipeline as it is
   * @param size bytes it took on the wire
   */
  public handleBurst(message: unknown, size = 0): Promise<void> {
    if (this.finished) return resolved

    this.received += size
    if (!this.completing) {
      this.completing = true
      this.outbound.bursting = true
      setImmediate(this.completeRead)
    }

    return this.queue.runWith(this.readOnly, message)
  }

  /**
   * Socket has room again, so try the queued writes
   */
  public handleDrain(): void {
    this.outbound.drain()
  }

  /**
   * The socket is gone, wind everything down
   */
  public handleClose(): Promise<void> {
    return this.finish()
  }

  /**
   * Socket errors go through the queue to exceptionCaught
   * @param error from Bun or the outbound buffer
   */
  public handleError(error: unknown): Promise<void> {
    return this.execute((): Promise<void> =>
      this.pipeline.fireExceptionCaught(error),
    )
  }

  /**
   * Reports a failed sync write
   * @param error why the write failed
   */
  public handleWriteFailure(error: unknown): void {
    if (this.finished) return

    void this.handleError(error)
  }

  /**
   * Turns a throw or rejection into exceptionCaught instead of a lost error
   * @param task what execute was given
   */
  private guard(task: () => void | Promise<void>): void | Promise<void> {
    let result: void | Promise<void>
    try {
      result = task()
    } catch (error) {
      return this.pipeline.fireExceptionCaught(error)
    }

    const waiting = pending(result)
    if (waiting === null) return resolved
    return waiting.catch((error: unknown): Promise<void> =>
      this.pipeline.fireExceptionCaught(error),
    )
  }

  /**
   * channelRead then channelReadComplete, skipping the extra await when it can
   * @param message bytes or a packet from the transport
   */
  private read(message: unknown): Promise<void> {
    const outbound = this.outbound
    OutboundBuffer.enter()
    try {
      let reading: Promise<void>
      outbound.reading = true
      try {
        reading = this.pipeline.fireChannelRead(message)
      } finally {
        outbound.reading = false
      }

      if (reading !== resolved) {
        outbound.settle()
        return reading.then(this.fireReadComplete)
      }

      return this.fireReadComplete()
    } finally {
      OutboundBuffer.leave()
    }
  }

  /**
   * Checked again after setup, since the socket can close while it runs
   */
  private canActivate(): boolean {
    return !this.active && !this.finished
  }

  /**
   * Where reserve hands out room, valid until the next reserve
   */
  public get stagingBuffer(): Uint8Array {
    return this.outbound.stagingBuffer
  }

  /**
   * Makes room for a small sync write straight in the outbound buffer, returns the offset into stagingBuffer or -1
   * @param size bytes about to be written
   */
  public reserve(size: number): number {
    return this.outbound.reserve(size)
  }

  /**
   * Finishes a staged write, flushing if a flush is waiting on it
   * @param unused bytes at the end of the reservation that were not written
   */
  public commitStaged(unused = 0): void {
    this.outbound.commit(unused)
    if (this.pipeline.tracker.flushCarried) {
      const flushing = this.outbound.flush()
      if (flushing !== resolved) void protect(flushing)
    }
  }

  /**
   * Queues bytes for the socket and flushes if a flush is waiting on them
   * @param bytes encoded bytes
   * @param recipient UDP target, or null
   * @param discard nobody's waiting on it
   */
  private send(
    bytes: Uint8Array,
    recipient: PacketAddress | null,
    discard: boolean,
  ): Promise<void> {
    const promise = this.outbound.add(bytes, recipient, discard)

    if (this.pipeline.tracker.flushCarried) {
      const flushing = this.outbound.flush()
      if (flushing !== resolved) void protect(flushing)
    }

    return promise
  }

  /**
   * What close turns into at the head, resolves without waiting for closed
   */
  private shutdown(): Promise<void> {
    if (this.transport.datagram) this.outbound.drain()
    else this.outbound.release()

    if (!this.finished) this.transport.end()

    void this.finish()
    return Promise.resolve()
  }

  /**
   * Safe to call more than once, rejects pending writes and fires channelInactive if we were active
   */
  private finish(): Promise<void> {
    if (this.finished) return this.closed
    this.finished = true

    const wasActive = this.active
    this.active = false
    this.outbound.fail(new Error('Channel is closed'))
    void this.execute(async (): Promise<void> => {
      if (wasActive) await this.pipeline.fireChannelInactive()
    }).finally((): void => {
      this.closing.resolve(undefined)
    })
    return this.closed
  }
}
