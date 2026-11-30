import type {
  ChannelHandler,
  DuplexHandler,
  InboundEvent,
  OutboundEvent,
} from '../handler/index.ts'
import { DuplexHandlerAdapter } from '../handler/duplex/index.ts'
import { InboundHandlerAdapter } from '../handler/inbound/index.ts'
import { OutboundHandlerAdapter } from '../handler/outbound/index.ts'
import type { Pipeline } from '../pipeline/index.ts'
import type { WriteTracker } from '../pipeline/tracker/index.ts'
import { ByteBuf } from '../../buffer/index.ts'
import { adopt, pending, protect, resolved } from '../resolved/index.ts'
import type { Channel } from '../index.ts'

/**
 * One link in the pipeline's chain, what handlers use to pass things along
 * @class
 */
export class HandlerContext {
  /**
   * One bit per callback, so a lookup is a single AND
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
    writeSync: 1024,
  }

  /**
   * The base classes' pass-through methods, which never need calling
   */
  private static readonly defaults: ReadonlySet<unknown> =
    HandlerContext.collectDefaults()

  /**
   * Unique within the pipeline, used for lookups and removal
   */
  public readonly name: string

  /**
   * Pipeline this link belongs to
   */
  public readonly pipeline: Pipeline

  /**
   * Neighbour towards the head, null for the head itself
   */
  public previous: HandlerContext | null

  /**
   * Neighbour towards the tail, null for the tail itself
   */
  public next: HandlerContext | null

  /**
   * Same handler typed as duplex so we can probe for any callback
   */
  private readonly target: DuplexHandler

  /**
   * Which callbacks this handler really implements, defaults left out
   */
  private readonly mask: number

  /**
   * Whether the handler has writeSync
   */
  private readonly takesSync: boolean

  /**
   * Pipeline version the cached lookups belong to
   */
  private cachedAt: number

  /**
   * Next context that reads, cached
   */
  private reader: HandlerContext | null

  /**
   * Next context that wants read complete, cached
   */
  private completer: HandlerContext | null

  /**
   * Next context that writes, cached
   */
  private writer: HandlerContext | null

  /**
   * Next context that flushes, cached
   */
  private flusher: HandlerContext | null

  /**
   * Pipeline does the linking, this only stores the pieces
   * @param pipeline owner of this link
   * @param name label for the handler
   * @param handler the thing doing the work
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
    this.takesSync = (this.mask & HandlerContext.bits.writeSync) !== 0
    this.cachedAt = -1
    this.reader = null
    this.completer = null
    this.writer = null
    this.flusher = null
  }

  /**
   * Masks by prototype, so each handler class is worked out once
   */
  private static readonly masks: WeakMap<object, number> = new WeakMap<
    object,
    number
  >()

  /**
   * Every callback name the mask covers
   */
  private static readonly events: readonly string[] = Object.keys(
    HandlerContext.bits,
  )

  /**
   * Gathers the pass-through methods from the base classes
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
   * Works out which callbacks a handler overrides
   * @param handler the handler being added
   */
  private static maskOf(handler: DuplexHandler): number {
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
   * Whether a handler carries callbacks as its own properties, which rules out caching
   * @param handler the handler being added
   */
  private static hasOwnCallbacks(handler: DuplexHandler): boolean {
    for (const event of HandlerContext.events) {
      if (Object.hasOwn(handler, event)) return true
    }

    return false
  }

  /**
   * Builds the mask by looking up each callback
   * @param handler the handler being added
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
   * Whatever was added to the pipeline under this name
   */
  public get handler(): ChannelHandler {
    return this.target
  }

  /**
   * Shortcut for pipeline.channel
   */
  public get channel(): Channel {
    return this.pipeline.channel
  }

  /**
   * Tells the next inbound handler the connection is up
   */
  public fireChannelActive(): Promise<void> {
    return this.dispatch('channelActive', undefined)
  }

  /**
   * Tells the next inbound handler the connection has gone
   */
  public fireChannelInactive(): Promise<void> {
    return this.dispatch('channelInactive', undefined)
  }

  /**
   * Hands a message to the next handler that reads
   * @param message whatever you want the next handler to see
   */
  public fireChannelRead(message: unknown): Promise<void> {
    if (this.cachedAt !== this.pipeline.version) this.refresh()
    const target = this.reader

    return target === null ? resolved : target.invokeRead(message)
  }

  /**
   * Lets later handlers know this batch of reads is done
   */
  public fireChannelReadComplete(): Promise<void> {
    if (this.cachedAt !== this.pipeline.version) this.refresh()
    const target = this.completer

    return target === null
      ? resolved
      : target.invoke('channelReadComplete', undefined)
  }

  /**
   * Forwards a writability flip to the next handler that cares
   */
  public fireChannelWritabilityChanged(): Promise<void> {
    return this.dispatch('channelWritabilityChanged', undefined)
  }

  /**
   * Sends your own event down the pipeline, like an idle notice
   * @param event anything later handlers know how to recognise
   */
  public fireUserEventTriggered(event: unknown): Promise<void> {
    return this.dispatch('userEventTriggered', event)
  }

  /**
   * Hands an error to the next handler with exceptionCaught
   * @param error whatever went wrong
   */
  public fireExceptionCaught(error: unknown): Promise<void> {
    const target = this.findInbound('exceptionCaught')

    return target === null ? resolved : target.notify(error)
  }

  /**
   * Passes a message to the next outbound handler, rejects if none takes it
   * @param message what to send
   */
  public write(message: unknown): Promise<void> {
    if (message instanceof ByteBuf) message.detach()
    const pipeline = this.pipeline
    pipeline.tracker.forwarded(this)
    if (this.cachedAt !== pipeline.version) this.refresh()
    const target = this.writer
    if (target === null) {
      return protect(Promise.reject(new Error('Write is not handled')))
    }

    if (!pipeline.syncing) return protect(target.send(message))

    pipeline.syncing = false
    const result = target.send(message)
    pipeline.syncing = true
    return protect(result)
  }

  /**
   * Asks the outbound handlers ahead of us to push queued writes out
   */
  public flush(): Promise<void> {
    if (this.cachedAt !== this.pipeline.version) this.refresh()
    const target = this.flusher

    return protect(target === null ? resolved : target.pushFlush())
  }

  /**
   * Whether the next write lands on the socket with no outbound handler in between
   */
  public get writesToSocket(): boolean {
    if (this.cachedAt !== this.pipeline.version) this.refresh()
    const target = this.writer

    return target !== null && target.previous === null
  }

  /**
   * Writes without waiting
   * @param message whatever the next outbound handler expects
   */
  public writeSync(message: unknown): void {
    const pipeline = this.pipeline
    pipeline.tracker.forwarded(this)
    if (this.cachedAt !== pipeline.version) this.refresh()
    const target = this.writer
    if (target === null) return
    if (target.takesSync && target.takeSync(message)) return
    if (message instanceof ByteBuf) message.detach()

    const previous = pipeline.syncing
    pipeline.syncing = true
    const result =
      target.previous === null
        ? target.sendAtHead(message)
        : target.sendTracked(pipeline.tracker, message)
    pipeline.syncing = previous
    if (result !== resolved) pipeline.watch(result)
  }

  /**
   * writeSync plus a flush, for when you don't care how it went
   * @param message what to send
   */
  public writeAndFlushSync(message: unknown): void {
    this.writeSync(message)
    void this.flush()
  }

  /**
   * The promise follows the write, the flush isn't awaited
   * @param message what to send
   */
  public writeAndFlush(message: unknown): Promise<void> {
    const promise = this.write(message)

    void this.flush()
    return promise
  }

  /**
   * Sends a close request towards the head from this point
   */
  public close(): Promise<void> {
    const target = this.findOutbound('close')

    const promise =
      target === null
        ? Promise.reject(new Error('Close is not handled'))
        : target.shut()
    void promise.catch((): undefined => undefined)
    return promise
  }

  /**
   * Skips handlers that don't implement the event, resolves if nobody does
   * @param event which callback to look for
   * @param argument message or event payload, undefined for the rest
   */
  private dispatch(event: InboundEvent, argument: unknown): Promise<void> {
    const target = this.findInbound(event)

    return target === null ? resolved : target.invoke(event, argument)
  }

  /**
   * Looks up the hot neighbours again after the links changed
   */
  private refresh(): void {
    this.reader = this.findInbound('channelRead')
    this.completer = this.findInbound('channelReadComplete')
    this.writer = this.findOutbound('write')
    this.flusher = this.findOutbound('flush')
    this.cachedAt = this.pipeline.version
  }

  /**
   * Walks towards the tail, null if we fall off the end
   * @param event callback the handler must have
   */
  private findInbound(event: InboundEvent): HandlerContext | null {
    let context = this.next

    const bit = HandlerContext.bits[event]
    while (context !== null && (context.mask & bit) === 0) {
      context = context.next
    }

    return context
  }

  /**
   * Walks towards the head, null if we fall off the end
   * @param event callback the handler must have
   */
  private findOutbound(event: OutboundEvent): HandlerContext | null {
    let context = this.previous

    const bit = HandlerContext.bits[event]
    while (context !== null && (context.mask & bit) === 0) {
      context = context.previous
    }

    return context
  }

  /**
   * Runs our handler's callback, turning throws and rejections into exceptionCaught
   * @param event which callback to run
   * @param argument message or event payload, if any
   */
  private invoke(event: InboundEvent, argument: unknown): Promise<void> {
    let result: void | Promise<void>
    try {
      result = this.call(event, argument)
    } catch (error) {
      return this.fail(error)
    }

    const waiting = pending(result)
    if (waiting === null) return resolved
    return waiting.catch((error: unknown): Promise<void> => this.fail(error))
  }

  /**
   * invoke for channelRead alone, the one callback that runs per message
   * @param message what came in
   */
  private invokeRead(message: unknown): Promise<void> {
    let result: void | Promise<void>
    try {
      result = this.target.channelRead?.(this, message)
    } catch (error) {
      return this.fail(error)
    }

    if (result === undefined || result === resolved) return resolved

    const waiting = result instanceof Promise ? result : adopt(result)
    return waiting.catch((error: unknown): Promise<void> => this.fail(error))
  }

  /**
   * Plain switch so each callback gets the right arguments
   * @param event which callback to run
   * @param argument ignored by the callbacks that take none
   */
  private call(event: InboundEvent, argument: unknown): void | Promise<void> {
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
   * Our own exceptionCaught gets first go, otherwise it moves down the line
   * @param error what our handler threw
   */
  private fail(error: unknown): Promise<void> {
    if (this.target.exceptionCaught === undefined) {
      return this.fireExceptionCaught(error)
    }

    return this.notify(error)
  }

  /**
   * Runs exceptionCaught, and only logs if that throws too, to avoid loops
   * @param error passed to the handler
   */
  private notify(error: unknown): Promise<void> {
    let result: void | Promise<void>
    try {
      result = this.target.exceptionCaught?.(this, error)
    } catch (failure) {
      this.report(failure)
      return resolved
    }

    const waiting = pending(result)
    if (waiting === null) return resolved
    return waiting.catch((failure: unknown): void => {
      this.report(failure)
    })
  }

  /**
   * Dead end for errors raised inside exceptionCaught
   * @param failure what the error handler threw
   */
  private report(failure: unknown): void {
    this.pipeline.logger.warn({ err: failure }, 'Error handler failed')
  }

  /**
   * Runs our write and tells the tracker, so flushes wait for it to forward
   * @param message what to send
   */
  private send(message: unknown): Promise<void> {
    if (this.previous === null) return this.sendAtHead(message)

    return this.sendTracked(this.pipeline.tracker, message)
  }

  /**
   * Runs our write between the tracker's begin and returned
   * @param tracker the pipeline's tracker
   * @param message what to send
   */
  private sendTracked(tracker: WriteTracker, message: unknown): Promise<void> {
    const pass = tracker.begin(this)

    let result: Promise<void>
    try {
      result = this.target.write?.(this, message) ?? resolved
    } catch (error) {
      result = Promise.reject(
        error instanceof Error
          ? error
          : new Error('Write failed', { cause: error }),
      )
    }

    tracker.returned(pass, result)
    return result
  }

  /**
   * Offers our handler the write on the spot, reporting a throw to exceptionCaught
   * @param message what to send
   */
  private takeSync(message: unknown): boolean {
    try {
      return this.target.writeSync?.(this, message) === true
    } catch (error) {
      void this.fireExceptionCaught(error)
      return true
    }
  }

  /**
   * Head has nowhere to forward to, so tracking is skipped
   * @param message what to send
   */
  private sendAtHead(message: unknown): Promise<void> {
    try {
      return this.target.write?.(this, message) ?? resolved
    } catch (error) {
      return Promise.reject(
        error instanceof Error
          ? error
          : new Error('Write failed', { cause: error }),
      )
    }
  }

  /**
   * Runs our flush, turning a throw into a rejection
   */
  private pushFlush(): Promise<void> {
    try {
      return this.target.flush?.(this) ?? resolved
    } catch (error) {
      return Promise.reject(
        error instanceof Error
          ? error
          : new Error('Flush failed', { cause: error }),
      )
    }
  }

  /**
   * Runs our close, async so a throw comes back as a rejection
   */
  private async shut(): Promise<void> {
    await this.target.close?.(this)
  }
}
