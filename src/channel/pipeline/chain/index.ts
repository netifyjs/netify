import type { Logger } from '../../../logger/index.ts'
import type { Channel } from '../../connection/index.ts'
import { HandlerContext } from '../../context/slot/index.ts'
import type { ChannelHandler } from '../../handler/contracts/any/index.ts'
import type { OutboundHandler } from '../../handler/contracts/outbound/index.ts'
import { TailHandler } from '../tail/index.ts'

/**
 * The ordered chain of handlers on one channel, head at the socket end
 * @class
 */
export class Pipeline {
  /**
   * Channel the pipeline belongs to
   */
  public readonly channel: Channel

  /**
   * Where the tail and failing error handlers log
   */
  public readonly logger: Logger

  /**
   * Bumped on every change so contexts know to look up their neighbours again
   */
  public version: number

  /**
   * Socket end, turns writes into outbound bytes
   */
  private readonly head: HandlerContext

  /**
   * App end, logs what nobody handled
   */
  private readonly tail: HandlerContext

  /**
   * Contexts by name
   */
  private readonly contexts: Map<string, HandlerContext>

  /**
   * @param channel channel the pipeline belongs to
   * @param head handler at the socket end
   * @param logger where unhandled things are logged
   */
  public constructor(channel: Channel, head: OutboundHandler, logger: Logger) {
    this.channel = channel
    this.logger = logger
    this.version = 0
    this.head = new HandlerContext(this, 'head', head)
    this.tail = new HandlerContext(this, 'tail', new TailHandler(logger))
    this.contexts = new Map<string, HandlerContext>()

    this.head.next = this.tail
    this.tail.previous = this.head
    HandlerContext.refreshChain(this.head, this.tail)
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
   * Takes a handler out and hands it back
   * @param name which handler to take out
   */
  public remove(name: string): ChannelHandler {
    const context = this.require(name)
    const { previous, next } = context

    if (previous !== null) previous.next = next
    if (next !== null) next.previous = previous
    this.contexts.delete(name)
    this.version += 1
    HandlerContext.refreshChain(this.head, this.tail)
    context.refresh()
    this.removed(context)
    return context.handler
  }

  /**
   * Swaps a handler for another in the same spot and hands back the old one
   * @param base name of the handler to replace
   * @param name name for the new one
   * @param handler the new one
   */
  public replace(
    base: string,
    name: string,
    handler: ChannelHandler,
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
    HandlerContext.refreshChain(this.head, this.tail)
    context.refresh()
    this.added(replacement)
    this.removed(context)
    return context.handler
  }

  /**
   * The handler under a name, or null
   * @param name which handler
   */
  public get(name: string): ChannelHandler | null {
    return this.contexts.get(name)?.handler ?? null
  }

  /**
   * The first handler of a class, or null
   * @param type the class
   */
  public find<T extends ChannelHandler>(
    type: abstract new (...parameters: never[]) => T,
  ): T | null {
    for (let context = this.head.next; context !== null;) {
      const handler = context.handler
      if (context !== this.tail && handler instanceof type) return handler

      context = context.next
    }

    return null
  }

  /**
   * The context under a name, or null
   * @param name which handler
   */
  public context(name: string): HandlerContext | null {
    return this.contexts.get(name) ?? null
  }

  /**
   * Handler names from head to tail
   */
  public names(): string[] {
    const names: string[] = []

    for (let context = this.head.next; context !== null;) {
      if (context === this.tail) break

      names.push(context.name)
      context = context.next
    }

    return names
  }

  /**
   * Tells every handler the connection is up
   */
  public fireChannelActive(): void {
    this.head.fireChannelActive()
  }

  /**
   * Tells every handler the connection is gone
   */
  public fireChannelInactive(): void {
    this.head.fireChannelInactive()
  }

  /**
   * Hands a message to the first reader
   * @param message whatever came in
   */
  public fireChannelRead(message: unknown): void {
    this.head.fireChannelRead(message)
  }

  /**
   * Tells the handlers a read batch ended
   */
  public fireChannelReadComplete(): void {
    this.head.fireChannelReadComplete()
  }

  /**
   * Tells the handlers the channel crossed a water mark
   */
  public fireChannelWritabilityChanged(): void {
    this.head.fireChannelWritabilityChanged()
  }

  /**
   * Hands your own event to the handlers
   * @param event anything
   */
  public fireUserEventTriggered(event: unknown): void {
    this.head.fireUserEventTriggered(event)
  }

  /**
   * Hands an error to the handlers
   * @param error whatever was thrown
   */
  public fireExceptionCaught(error: unknown): void {
    this.head.fireExceptionCaught(error)
  }

  /**
   * Whether writes from the app end go straight to the head
   */
  public get writesToSocket(): boolean {
    return this.tail.writesToSocket
  }

  /**
   * Whether flushes from the app end go straight to the head
   */
  public get flushesToSocket(): boolean {
    return this.tail.flushesToSocket
  }

  /**
   * Writes from the app end
   * @param message what to send
   */
  public write(message: unknown): void {
    this.tail.write(message)
  }

  /**
   * Flushes from the app end
   */
  public flush(): void {
    this.tail.flush()
  }

  /**
   * Writes and flushes from the app end
   * @param message what to send
   */
  public writeAndFlush(message: unknown): void {
    this.tail.write(message)
    this.tail.flush()
  }

  /**
   * Closes from the app end and settles once the channel is closed
   */
  public close(): Promise<void> {
    return this.tail.close()
  }

  /**
   * Why a name can't be used, or null
   * @param name the name
   */
  private refusal(name: string): string | null {
    if (name === '') return 'Handler name is empty'
    if (this.contexts.has(name)) return 'Handler name is taken'

    return null
  }

  /**
   * The context under a name, or throws
   * @param name the name
   */
  private require(name: string): HandlerContext {
    const context = this.contexts.get(name)
    if (context === undefined) throw new Error('Handler is not found')

    return context
  }

  /**
   * Links a new context in after another
   * @param name its name
   * @param handler its handler
   * @param previous the context it follows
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
    HandlerContext.refreshChain(this.head, this.tail)
    this.added(context)
    return this
  }

  /**
   * Runs handlerAdded, handing a failure to exceptionCaught
   * @param context the new slot
   */
  private added(context: HandlerContext): void {
    try {
      context.handler.handlerAdded?.(context)
    } catch (error) {
      context.fireExceptionCaught(error)
    }
  }

  /**
   * Runs handlerRemoved, handing a failure to exceptionCaught
   * @param context the slot that went
   */
  private removed(context: HandlerContext): void {
    try {
      context.handler.handlerRemoved?.(context)
    } catch (error) {
      context.fireExceptionCaught(error)
    }
  }
}
