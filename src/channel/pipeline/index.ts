import { HandlerContext } from '../context/index.ts'
import type { ChannelHandler, OutboundHandler } from '../handler/index.ts'
import { TailHandler } from './tail/index.ts'
import { WriteTracker } from './tracker/index.ts'
import type { Logger } from '../../logger/index.ts'
import type { Channel } from '../index.ts'

export { HeadHandler } from './head/index.ts'
export type { Sink } from './head/index.ts'
export { TailHandler } from './tail/index.ts'
export { WriteTracker } from './tracker/index.ts'

/**
 * Every channel's chain of handlers, inbound runs head to tail and outbound the other way
 * @class
 */
export class Pipeline {
  /**
   * Channel this pipeline serves
   */
  public readonly channel: Channel

  /**
   * Where unhandled errors and dropped messages get logged
   */
  public readonly logger: Logger

  /**
   * Stops flushes from overtaking writes that handlers are still holding
   */
  public readonly tracker: WriteTracker

  /**
   * Set during writeSync so lower layers know nobody's awaiting the result
   */
  public syncing: boolean

  /**
   * Goes up whenever the links change, so contexts know their lookups are stale
   */
  public version: number

  /**
   * Fixed first link, turns outbound calls into bytes for the channel
   */
  private readonly head: HandlerContext

  /**
   * Fixed last link, logs whatever reaches it
   */
  private readonly tail: HandlerContext

  /**
   * Name lookup for every user handler, head and tail aren't in here
   */
  private readonly contexts: Map<string, HandlerContext>

  /**
   * handlerAdded and handlerRemoved calls that haven't settled yet
   */
  private readonly lifecycles: Set<Promise<void>>

  /**
   * Rejection callback for watch
   */
  private readonly refused: (error: unknown) => void

  /**
   * Last promise watch was given, or null
   */
  private watched: Promise<void> | null

  /**
   * Starts with just a head and tail linked together
   * @param channel the owner
   * @param head usually a HeadHandler wired to the channel
   * @param logger shared with the tail handler
   */
  public constructor(channel: Channel, head: OutboundHandler, logger: Logger) {
    this.channel = channel
    this.logger = logger
    this.tracker = new WriteTracker()
    this.syncing = false
    this.version = 0
    this.head = new HandlerContext(this, 'head', head)
    this.tail = new HandlerContext(this, 'tail', new TailHandler(logger))
    this.contexts = new Map<string, HandlerContext>()
    this.lifecycles = new Set<Promise<void>>()
    this.watched = null
    this.refused = (error: unknown): void => {
      channel.handleWriteFailure(error)
    }

    this.head.next = this.tail
    this.tail.previous = this.head
  }

  /**
   * Puts it right after the head, so it sees inbound events first
   * @param name must be unique in this pipeline
   * @param handler what to add
   */
  public addFirst<T extends ChannelHandler>(name: string, handler: T): this {
    return this.insert(name, handler, this.head)
  }

  /**
   * Puts it just before the tail, the usual spot for app logic
   * @param name must be unique in this pipeline
   * @param handler what to add
   */
  public addLast<T extends ChannelHandler>(name: string, handler: T): this {
    return this.insert(name, handler, this.tail.previous ?? this.head)
  }

  /**
   * Slots it in on the head side of an existing handler
   * @param base name of the handler to go before
   * @param name must be unique in this pipeline
   * @param handler what to add
   */
  public addBefore<T extends ChannelHandler>(
    base: string,
    name: string,
    handler: T,
  ): this {
    const context = this.require(base)
    return this.insert(name, handler, context.previous ?? this.head)
  }

  /**
   * Slots it in on the tail side of an existing handler
   * @param base name of the handler to go after
   * @param name must be unique in this pipeline
   * @param handler what to add
   */
  public addAfter<T extends ChannelHandler>(
    base: string,
    name: string,
    handler: T,
  ): this {
    return this.insert(name, handler, this.require(base))
  }

  /**
   * Throws if the name isn't there, otherwise hands back what was removed
   * @param name which handler to take out
   */
  public remove<T extends ChannelHandler>(name: string): T {
    const context = this.require(name)

    this.unlink(context)
    return context.handler as T
  }

  /**
   * Swaps a handler in place
   * @param base name of the handler to swap out
   * @param name for the new one, may reuse base
   * @param handler the replacement
   */
  public replace<T extends ChannelHandler>(
    base: string,
    name: string,
    handler: T,
  ): ChannelHandler {
    const context = this.require(base)
    const reason = name === base ? null : this.refusal(name)
    if (reason !== null) throw new Error(reason)

    const replacement = new HandlerContext(this, name, handler)
    const { previous, next } = context
    replacement.previous = previous
    replacement.next = next
    if (previous !== null) previous.next = replacement
    if (next !== null) next.previous = replacement
    context.previous = replacement
    context.next = replacement
    this.contexts.delete(base)
    this.contexts.set(name, replacement)
    this.version += 1

    this.track(replacement, (): void | Promise<void> =>
      handler.handlerAdded?.(replacement),
    )
    this.track(context, (): void | Promise<void> =>
      context.handler.handlerRemoved?.(context),
    )
    return context.handler
  }

  /**
   * Null if nothing's registered under that name
   * @param name what it was added as
   */
  public get<T extends ChannelHandler>(name: string): T | null {
    const handler = this.contexts.get(name)?.handler

    return handler === undefined ? null : (handler as T)
  }

  /**
   * Looks up a handler by class when you don't know its name, nearest the head wins
   * @param type class to match with instanceof
   */
  public find<T extends ChannelHandler>(
    type: abstract new (...parameters: never[]) => T,
  ): T | null {
    for (
      let context = this.head.next;
      context !== null;
      context = context.next
    ) {
      const handler = context.handler
      if (context !== this.tail && handler instanceof type) return handler
    }

    return null
  }

  /**
   * Handy for firing events from a particular point in the chain
   * @param name what the handler was added as
   */
  public context(name: string): HandlerContext | null {
    return this.contexts.get(name) ?? null
  }

  /**
   * Handler names in order, head and tail left out
   */
  public names(): string[] {
    const names: string[] = []

    for (let context = this.head.next; context !== this.tail;) {
      if (context === null) break
      names.push(context.name)
      context = context.next
    }

    return names
  }

  /**
   * Resolves once every handlerAdded and handlerRemoved has finished, including ones they trigger
   */
  public async settle(): Promise<void> {
    while (this.lifecycles.size > 0) {
      await Promise.all([...this.lifecycles])
    }
  }

  /**
   * Kicks off channelActive at the start of the chain
   */
  public fireChannelActive(): Promise<void> {
    return this.head.fireChannelActive()
  }

  /**
   * Kicks off channelInactive at the start of the chain
   */
  public fireChannelInactive(): Promise<void> {
    return this.head.fireChannelInactive()
  }

  /**
   * Feeds an incoming message to the first handler that reads
   * @param message usually a ByteBuf straight off the socket
   */
  public fireChannelRead(message: unknown): Promise<void> {
    return this.head.fireChannelRead(message)
  }

  /**
   * Called once the reads from one socket chunk have all gone through
   */
  public fireChannelReadComplete(): Promise<void> {
    return this.head.fireChannelReadComplete()
  }

  /**
   * Lets every handler know isWritable just flipped
   */
  public fireChannelWritabilityChanged(): Promise<void> {
    return this.head.fireChannelWritabilityChanged()
  }

  /**
   * Sends a custom event through the whole chain
   * @param event anything handlers know how to recognise
   */
  public fireUserEventTriggered(event: unknown): Promise<void> {
    return this.head.fireUserEventTriggered(event)
  }

  /**
   * Starts an error at the head so every handler gets a look
   * @param error whatever went wrong
   */
  public fireExceptionCaught(error: unknown): Promise<void> {
    return this.head.fireExceptionCaught(error)
  }

  /**
   * Sends through every outbound handler without flushing
   * @param message what to send
   */
  public write(message: unknown): Promise<void> {
    return this.tail.write(message)
  }

  /**
   * Like write but nobody gets a promise back
   * @param message what to send
   */
  public writeSync(message: unknown): void {
    this.tail.writeSync(message)
  }

  /**
   * Writes and flushes without waiting
   * @param message what to send
   */
  public writeAndFlushSync(message: unknown): void {
    this.tail.writeSync(message)
    void this.tail.flush()
  }

  /**
   * Pushes everything written so far out to the socket
   */
  public flush(): Promise<void> {
    return this.tail.flush()
  }

  /**
   * Write followed by a flush, the promise follows the write
   * @param message what to send
   */
  public writeAndFlush(message: unknown): Promise<void> {
    return this.tail.writeAndFlush(message)
  }

  /**
   * Sends a close through every outbound handler so they can tidy up first
   */
  public close(): Promise<void> {
    return this.tail.close()
  }

  /**
   * Reports a sync write's failure
   * @param promise what the outbound handler returned
   */
  public watch(promise: Promise<void>): void {
    if (promise === this.watched) return

    this.watched = promise
    void promise.then(undefined, this.refused)
  }

  /**
   * Error text if the name is empty or taken, or null
   * @param name proposed handler name
   */
  private refusal(name: string): string | null {
    if (name === '') return 'Handler name is empty'
    if (this.contexts.has(name)) return 'Handler name is taken'

    return null
  }

  /**
   * Like contexts.get but throws when the name is missing
   * @param name what the handler was added as
   */
  private require(name: string): HandlerContext {
    const context = this.contexts.get(name)
    if (context === undefined) throw new Error('Handler is not found')

    return context
  }

  /**
   * Splices a new context in and fires handlerAdded
   * @param name checked for clashes first
   * @param handler what to add
   * @param previous the new context goes right after this one
   */
  private insert(
    name: string,
    handler: ChannelHandler,
    previous: HandlerContext,
  ): this {
    const reason = this.refusal(name)
    if (reason !== null) throw new Error(reason)

    const context = new HandlerContext(this, name, handler)
    const next = previous.next
    context.previous = previous
    context.next = next
    previous.next = context
    if (next !== null) next.previous = context
    this.contexts.set(name, context)
    this.version += 1

    this.track(context, (): void | Promise<void> =>
      handler.handlerAdded?.(context),
    )
    return this
  }

  /**
   * Splices a context out and fires handlerRemoved
   * @param context the link to drop
   */
  private unlink(context: HandlerContext): void {
    const { previous, next } = context

    if (previous !== null) previous.next = next
    if (next !== null) next.previous = previous
    this.contexts.delete(context.name)
    this.version += 1

    this.track(context, (): void | Promise<void> =>
      context.handler.handlerRemoved?.(context),
    )
  }

  /**
   * Keeps the call in lifecycles until it settles so settle can wait on it
   * @param context where any error gets fired from
   * @param call handlerAdded or handlerRemoved, wrapped up
   */
  private track(
    context: HandlerContext,
    call: () => void | Promise<void>,
  ): void {
    const run = async (): Promise<void> => {
      try {
        await call()
      } catch (error) {
        await context.fireExceptionCaught(error)
      }
    }

    const promise = run()
    this.lifecycles.add(promise)
    void promise.finally((): void => {
      this.lifecycles.delete(promise)
    })
  }
}
