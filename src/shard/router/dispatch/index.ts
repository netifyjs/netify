import type { ShardLink } from '../../link/index.ts'
import type { ShardRouteOptions } from '../call/index.ts'
import type { ScatterHandler } from '../collector/index.ts'
import { RouteExchange } from '../exchange/index.ts'
import { ScatterFanout } from '../fanout/index.ts'
import type { RouteHandler } from '../handler/index.ts'
import type { RouteListener } from '../listener/index.ts'
import type { ShardRouterOptions } from '../options/index.ts'
import type { ScatterResult } from '../result/index.ts'
import type { ScatterOptions } from '../scatter/index.ts'
import { RouteWire } from '../wire/index.ts'

/**
 * Routes key-addressed RPC, fire-and-forget messages and scatter-gather calls across shards
 * @class
 */
export class ShardRouter {
  /**
   * Default internal topic prefix
   */
  public static readonly defaultTopicPrefix: string = 'netify:route:'

  /**
   * Default retry count on slot migration
   */
  public static readonly defaultRetries: number = 1

  /**
   * Default pause in milliseconds before retrying without a hint
   */
  public static readonly defaultRetryDelay: number = 25

  /**
   * Inter-shard transport link
   */
  private readonly link: ShardLink

  /**
   * Topic formatting and wire envelope helper
   */
  private readonly wire: RouteWire

  /**
   * Routed request and reply coordinator
   */
  private readonly exchange: RouteExchange

  /**
   * Scatter-gather coordinator
   */
  private readonly fanout: ScatterFanout

  /**
   * Local listeners for routed fire-and-forget messages
   */
  private readonly sendListeners: Map<string, RouteListener>

  /**
   * Whether the router has detached from the link
   */
  private closed: boolean

  /**
   * @param options validated router configuration
   */
  private constructor(options: ShardRouterOptions) {
    this.link = options.link
    this.wire = new RouteWire(
      options.topicPrefix ?? ShardRouter.defaultTopicPrefix,
    )
    this.exchange = new RouteExchange(
      options,
      this.wire,
      options.retries ?? ShardRouter.defaultRetries,
      options.retryDelay ?? ShardRouter.defaultRetryDelay,
    )
    this.fanout = new ScatterFanout(
      this.link,
      this.wire,
      options.timeout ?? null,
    )
    this.sendListeners = new Map<string, RouteListener>()
    this.closed = false
  }

  /**
   * Builds a router attached to a link and ownership table
   * @param options link, slots or shards, and retry settings
   */
  public static of(options: ShardRouterOptions): ShardRouter {
    const reason = ShardRouter.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    return new ShardRouter(options)
  }

  /**
   * Shard currently owning a key, or null
   * @param key routing key
   */
  public ownerOf(key: string | number): number | null {
    return this.exchange.ownerOf(key)
  }

  /**
   * Whether this shard currently owns a key
   * @param key routing key
   */
  public owns(key: string | number): boolean {
    return this.exchange.owns(key)
  }

  /**
   * Registers a request handler for a routed topic
   * @param topic routed topic name
   * @param handler produces the reply for owned keys
   */
  public handle<T, R>(topic: string, handler: RouteHandler<T, R>): this {
    if (this.closed) throw new Error('Router is closed')
    if (topic.length === 0) throw new RangeError('Topic is empty')

    this.exchange.register<T, R>(topic, handler)
    return this
  }

  /**
   * Registers a listener for routed fire-and-forget messages
   * @param topic routed topic name
   * @param listener receives routed payloads
   */
  public on<T>(
    topic: string,
    listener: (data: T, from: number, key: string) => void,
  ): this {
    if (this.closed) throw new Error('Router is closed')
    if (topic.length === 0) throw new RangeError('Topic is empty')

    const typed = listener as RouteListener
    this.sendListeners.set(topic, typed)
    this.link.on(
      this.wire.sendTopic(topic),
      (payload: unknown, from: number): void => {
        const entry = RouteWire.unpackEntry(payload)
        if (entry === null) return

        typed(entry[1], from, String(entry[0]))
      },
    )
    return this
  }

  /**
   * Registers a handler for scatter-gather calls
   * @param topic scatter topic name
   * @param handler computes this shard's contribution
   */
  public handleScatter<T, R>(
    topic: string,
    handler: ScatterHandler<T, R>,
  ): this {
    if (this.closed) throw new Error('Router is closed')
    if (topic.length === 0) throw new RangeError('Topic is empty')

    this.fanout.register<T, R>(topic, handler)
    return this
  }

  /**
   * Sends a routed request to the shard owning a key, retrying after slot moves
   * @param key routing key
   * @param topic routed topic name
   * @param data request payload
   * @param options per-call timeout and retry count
   */
  public async ask<R>(
    key: string | number,
    topic: string,
    data: unknown,
    options?: ShardRouteOptions,
  ): Promise<R> {
    return await this.exchange.ask<R>(key, topic, data, options)
  }

  /**
   * Sends a fire-and-forget message to the shard owning a key
   * @param key routing key
   * @param topic routed topic name
   * @param data message payload
   */
  public send(key: string | number, topic: string, data: unknown): boolean {
    if (this.closed) throw new Error('Router is closed')

    const owner = this.ownerOf(key)
    if (owner === null) return false

    if (owner === this.link.id) {
      this.sendListeners.get(topic)?.(data, this.link.id, String(key))
      return true
    }

    if (!this.link.has(owner)) return false

    return this.link.send(owner, this.wire.sendTopic(topic), [key, data])
  }

  /**
   * Fans out a request in parallel across cluster shards and collects every result
   * @param topic scatter topic name
   * @param data request payload
   * @param options timeout and local inclusion toggle
   */
  public async scatter<R>(
    topic: string,
    data: unknown,
    options?: ScatterOptions,
  ): Promise<readonly ScatterResult<R>[]> {
    if (this.closed) throw new Error('Router is closed')

    return await this.fanout.run<R>(topic, data, options)
  }

  /**
   * Detaches all handlers and listeners registered on the link
   */
  public close(): void {
    if (this.closed) return

    this.closed = true
    this.exchange.close()

    for (const topic of this.sendListeners.keys()) {
      this.link.off(this.wire.sendTopic(topic))
    }

    this.fanout.close()
    this.sendListeners.clear()
  }

  /**
   * Reason the options are unusable, or null
   * @param options caller settings
   */
  private static refusal(options: ShardRouterOptions): string | null {
    if (!options.link.isOpen) return 'Link is closed'

    const hasSlots = options.slots !== undefined
    const hasShards = options.shards !== undefined
    if (hasSlots === hasShards) {
      return 'Exactly one of slots or shards is required'
    }

    if (options.slots !== undefined && options.slots.link !== options.link) {
      return 'Slots link does not match'
    }

    const prefix = options.topicPrefix ?? ShardRouter.defaultTopicPrefix
    if (prefix.length === 0) return 'Topic prefix is empty'

    const retries = options.retries ?? ShardRouter.defaultRetries
    if (!Number.isInteger(retries) || retries < 0) return 'Retries is invalid'

    const retryDelay = options.retryDelay ?? ShardRouter.defaultRetryDelay
    if (
      !Number.isFinite(retryDelay) ||
      retryDelay < 0 ||
      retryDelay > RouteWire.maxDelay
    ) {
      return 'Retry delay is invalid'
    }

    if (
      options.timeout !== undefined &&
      (!Number.isFinite(options.timeout) ||
        options.timeout <= 0 ||
        options.timeout > RouteWire.maxDelay)
    ) {
      return 'Timeout is invalid'
    }

    return null
  }
}
