import type {
  ChannelHandler,
  DuplexHandler,
  InboundEvent,
  OutboundEvent,
  Outcome,
} from '../handler/index.ts'
import { DuplexHandlerAdapter } from '../handler/duplex/index.ts'
import { InboundHandlerAdapter } from '../handler/inbound/index.ts'
import { OutboundHandlerAdapter } from '../handler/outbound/index.ts'
import { HeadHandler } from '../pipeline/head/index.ts'
import type { Pipeline } from '../pipeline/index.ts'
import { TailHandler } from '../pipeline/tail/index.ts'
import type { Channel } from '../index.ts'

/**
 * A handler's place in a pipeline, and how it passes things along
 * @class
 */
export class HandlerContext {
  /**
   * One bit per event a handler can override
   */
  private static readonly bits: Readonly<
    Record<InboundEvent | OutboundEvent, number>
  > = {
    channelActive: 1,
    channelInactive: 2,
    channelRead: 4,
    channelReadComplete: 8,
    channelWritabilityChanged: 16,
    userEventTriggered: 32,
    exceptionCaught: 64,
    write: 128,
    flush: 256,
    close: 512,
  }

  /**
   * Methods the adapters provide, which only pass things on
   */
  private static readonly defaults: ReadonlySet<unknown> =
    HandlerContext.collectDefaults()

  /**
   * Masks already worked out, by prototype
   */
  private static readonly masks: WeakMap<object, number> = new WeakMap<
    object,
    number
  >()

  /**
   * Every event name, for spotting callbacks set on the instance
   */
  private static readonly events: readonly string[] = Object.keys(
    HandlerContext.bits,
  )

  /**
   * Fixed event mask for HeadHandler
   */
  private static readonly headMask: number =
    HandlerContext.bits.write |
    HandlerContext.bits.flush |
    HandlerContext.bits.close

  /**
   * Fixed event mask for TailHandler
   */
  private static readonly tailMask: number =
    HandlerContext.bits.channelRead | HandlerContext.bits.exceptionCaught

  /**
   * Name it was added under
   */
  public readonly name: string

  /**
   * Pipeline it sits in
   */
  public readonly pipeline: Pipeline

  /**
   * Context nearer the socket, or null at the head
   */
  public previous: HandlerContext | null

  /**
   * Context nearer the app, or null at the tail
   */
  public next: HandlerContext | null

  /**
   * The handler itself
   */
  private readonly target: DuplexHandler

  /**
   * Events the handler overrides
   */
  private readonly mask: number

  /**
   * Cached callback handing a rejected promise from the handler to exceptionCaught, or null
   */
  private onRejected: ((error: unknown) => void) | null

  /**
   * Pipeline version the cached targets belong to
   */
  private cachedAt: number

  /**
   * Next context that reads, or null
   */
  private reader: HandlerContext | null

  /**
   * Next context that wants the end of a read, or null
   */
  private completer: HandlerContext | null

  /**
   * Previous context that writes, or null
   */
  private writer: HandlerContext | null

  /**
   * Previous context that flushes, or null
   */
  private flusher: HandlerContext | null

  /**
   * Whether writes go straight to the socket head
   */
  private directWrite: boolean

  /**
   * Whether flushes go straight to the socket head
   */
  private directFlush: boolean

  /**
   * @param pipeline pipeline it sits in
   * @param name name it was added under
   * @param handler the handler itself
   */
  public constructor(
    pipeline: Pipeline,
    name: string,
    handler: ChannelHandler,
  ) {
    this.name = name
    this.pipeline = pipeline
    this.previous = null
    this.next = null
    this.target = handler
    this.mask = HandlerContext.maskOf(handler)
    this.onRejected = null
    this.cachedAt = -1
    this.reader = null
    this.completer = null
    this.writer = null
    this.flusher = null
    this.directWrite = false
    this.directFlush = false
  }

  /**
   * The handler in this slot
   */
  public get handler(): ChannelHandler {
    return this.target
  }

  /**
   * The channel the pipeline belongs to
   */
  public get channel(): Channel {
    return this.pipeline.channel
  }

  /**
   * Whether the next write lands straight in the channel's outbound bytes
   */
  public get writesToSocket(): boolean {
    if (this.cachedAt !== this.pipeline.version) this.refresh()

    return this.directWrite
  }

  /**
   * Whether the next flush lands straight on the channel's outbound side
   */
  public get flushesToSocket(): boolean {
    if (this.cachedAt !== this.pipeline.version) this.refresh()

    return this.directFlush
  }

  /**
   * Tells the next handler the connection is up
   */
  public fireChannelActive(): void {
    this.find('channelActive')?.invoke('channelActive', undefined)
  }

  /**
   * Tells the next handler the connection is gone
   */
  public fireChannelInactive(): void {
    this.find('channelInactive')?.invoke('channelInactive', undefined)
  }

  /**
   * Hands a message to the next handler that reads
   * @param message whatever came in or was decoded
   */
  public fireChannelRead(message: unknown): void {
    if (this.cachedAt !== this.pipeline.version) this.refresh()

    this.reader?.read(message)
  }

  /**
   * Tells the next handler a read batch ended
   */
  public fireChannelReadComplete(): void {
    if (this.cachedAt !== this.pipeline.version) this.refresh()

    this.completer?.completeRead()
  }

  /**
   * Tells the next handler the channel crossed a water mark
   */
  public fireChannelWritabilityChanged(): void {
    this.find('channelWritabilityChanged')?.invoke(
      'channelWritabilityChanged',
      undefined,
    )
  }

  /**
   * Hands your own event to the next handler
   * @param event anything
   */
  public fireUserEventTriggered(event: unknown): void {
    this.find('userEventTriggered')?.invoke('userEventTriggered', event)
  }

  /**
   * Hands an error to the next handler
   * @param error whatever was thrown
   */
  public fireExceptionCaught(error: unknown): void {
    this.find('exceptionCaught')?.notify(error)
  }

  /**
   * Hands a message to the previous handler that writes
   * @param message what to send
   */
  public write(message: unknown): void {
    if (this.cachedAt !== this.pipeline.version) this.refresh()
    if (this.directWrite) {
      this.pipeline.channel.queueOutbound(message)
      return
    }

    this.writer?.send(message)
  }

  /**
   * Asks the previous handlers to flush
   */
  public flush(): void {
    if (this.cachedAt !== this.pipeline.version) this.refresh()
    if (this.directFlush) {
      this.pipeline.channel.flushDirect()
      return
    }

    this.flusher?.push()
  }

  /**
   * Writes a message and flushes
   * @param message what to send
   */
  public writeAndFlush(message: unknown): void {
    if (this.cachedAt !== this.pipeline.version) this.refresh()
    if (this.directWrite) this.pipeline.channel.queueOutbound(message)
    else this.writer?.send(message)

    if (this.cachedAt !== this.pipeline.version) this.refresh()
    if (this.directFlush) this.pipeline.channel.flushDirect()
    else this.flusher?.push()
  }

  /**
   * Starts closing through the previous handlers and settles once the channel is closed
   */
  public close(): Promise<void> {
    let context = this.previous
    const bit = HandlerContext.bits.close
    while (context !== null && (context.mask & bit) === 0) {
      context = context.previous
    }

    context?.shut()
    return this.channel.closed
  }

  /**
   * Adapter methods, which only pass events on
   */
  private static collectDefaults(): ReadonlySet<unknown> {
    const prototypes: readonly object[] = [
      InboundHandlerAdapter.prototype,
      OutboundHandlerAdapter.prototype,
      DuplexHandlerAdapter.prototype,
    ]
    const defaults = new Set<unknown>()

    for (const prototype of prototypes) {
      for (const event of Object.keys(HandlerContext.bits)) {
        defaults.add(Reflect.get(prototype, event) as unknown)
      }
    }

    return defaults
  }

  /**
   * Events a handler overrides, shared by handlers of one class
   * @param handler the handler
   */
  private static maskOf(handler: DuplexHandler): number {
    if (handler.constructor === HeadHandler) return HandlerContext.headMask
    if (handler.constructor === TailHandler) return HandlerContext.tailMask

    const prototype: unknown = Object.getPrototypeOf(handler)
    const shared =
      typeof prototype === 'object' &&
      prototype !== null &&
      prototype !== Object.prototype &&
      !HandlerContext.hasOwnCallbacks(handler)

    if (shared) {
      const cached = HandlerContext.masks.get(prototype)
      if (cached !== undefined) return cached
    }

    const mask = HandlerContext.computeMask(handler)
    if (shared) HandlerContext.masks.set(prototype, mask)
    return mask
  }

  /**
   * Whether callbacks were set on the instance itself
   * @param handler the handler
   */
  private static hasOwnCallbacks(handler: DuplexHandler): boolean {
    for (const event of HandlerContext.events) {
      if (Object.hasOwn(handler, event)) return true
    }

    return false
  }

  /**
   * Works out the mask from the handler's methods
   * @param handler the handler
   */
  private static computeMask(handler: DuplexHandler): number {
    let mask = 0

    for (const [event, bit] of Object.entries(HandlerContext.bits)) {
      const method = Reflect.get(handler, event) as unknown
      if (method !== undefined && !HandlerContext.defaults.has(method)) {
        mask |= bit
      }
    }

    return mask
  }

  /**
   * Looks up the next readers and previous writers again
   */
  private refresh(): void {
    this.reader = this.find('channelRead')
    this.completer = this.find('channelReadComplete')
    this.writer = this.behind('write')
    this.flusher = this.behind('flush')
    this.directWrite = this.writer?.previous === null
    this.directFlush = this.flusher?.previous === null
    this.cachedAt = this.pipeline.version
  }

  /**
   * Next context that overrides an inbound event, or null
   * @param event the event
   */
  private find(event: InboundEvent): HandlerContext | null {
    let context = this.next
    const bit = HandlerContext.bits[event]

    while (context !== null && (context.mask & bit) === 0) {
      context = context.next
    }

    return context
  }

  /**
   * Previous context that overrides an outbound event, or null
   * @param event the event
   */
  private behind(event: OutboundEvent): HandlerContext | null {
    let context = this.previous
    const bit = HandlerContext.bits[event]

    while (context !== null && (context.mask & bit) === 0) {
      context = context.previous
    }

    return context
  }

  /**
   * Runs the handler's channelRead
   * @param message whatever came in
   */
  private read(message: unknown): void {
    let outcome: Outcome
    try {
      outcome = this.target.channelRead?.(this, message)
    } catch (error) {
      this.fail(error)
      return
    }

    if (outcome !== undefined && outcome instanceof Promise) {
      outcome.then(undefined, this.rejected)
    }
  }

  /**
   * Runs the handler's channelReadComplete
   */
  private completeRead(): void {
    let outcome: Outcome
    try {
      outcome = this.target.channelReadComplete?.(this)
    } catch (error) {
      this.fail(error)
      return
    }

    if (outcome !== undefined && outcome instanceof Promise) {
      outcome.then(undefined, this.rejected)
    }
  }

  /**
   * Lazily allocates the rejection handler for async callbacks
   */
  private get rejected(): (error: unknown) => void {
    this.onRejected ??= (error: unknown): void => {
      this.fail(error)
    }
    return this.onRejected
  }

  /**
   * Runs one of the handler's inbound methods
   * @param event which one
   * @param argument the event object, if it takes one
   */
  private invoke(event: InboundEvent, argument: unknown): void {
    let outcome: Outcome
    try {
      outcome = this.call(event, argument)
    } catch (error) {
      this.fail(error)
      return
    }

    if (outcome !== undefined && outcome instanceof Promise) {
      outcome.then(undefined, this.rejected)
    }
  }

  /**
   * Calls the method for an event
   * @param event which one
   * @param argument the event object, if it takes one
   */
  private call(event: InboundEvent, argument: unknown): Outcome {
    const handler = this.target

    switch (event) {
      case 'channelRead':
        return handler.channelRead?.(this, argument)
      case 'channelReadComplete':
        return handler.channelReadComplete?.(this)
      case 'channelActive':
        return handler.channelActive?.(this)
      case 'channelInactive':
        return handler.channelInactive?.(this)
      case 'channelWritabilityChanged':
        return handler.channelWritabilityChanged?.(this)
      case 'userEventTriggered':
        return handler.userEventTriggered?.(this, argument)
      case 'exceptionCaught':
        return handler.exceptionCaught?.(this, argument)
    }
  }

  /**
   * Hands an error from this handler to its own exceptionCaught, or the next one
   * @param error whatever was thrown
   */
  private fail(error: unknown): void {
    if ((this.mask & HandlerContext.bits.exceptionCaught) === 0) {
      this.fireExceptionCaught(error)
      return
    }

    this.notify(error)
  }

  /**
   * Runs the handler's exceptionCaught
   * @param error whatever was thrown
   */
  private notify(error: unknown): void {
    let outcome: Outcome
    try {
      outcome = this.target.exceptionCaught?.(this, error)
    } catch (failure) {
      this.report(failure)
      return
    }

    if (!(outcome instanceof Promise)) return

    outcome.then(undefined, (failure: unknown): void => {
      this.report(failure)
    })
  }

  /**
   * Logs an error handler that failed itself
   * @param failure what it threw
   */
  private report(failure: unknown): void {
    this.pipeline.logger.warn({ err: failure }, 'Error handler failed')
  }

  /**
   * Runs the handler's write
   * @param message what to send
   */
  private send(message: unknown): void {
    try {
      this.target.write?.(this, message)
    } catch (error) {
      this.fail(error)
    }
  }

  /**
   * Runs the handler's flush
   */
  private push(): void {
    try {
      this.target.flush?.(this)
    } catch (error) {
      this.fail(error)
    }
  }

  /**
   * Runs the handler's close
   */
  private shut(): void {
    try {
      this.target.close?.(this)
    } catch (error) {
      this.fail(error)
    }
  }
}
