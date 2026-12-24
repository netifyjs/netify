import { ConsoleLogger, type Logger } from '../../../logger/index.ts'
import { News } from '../../../news/index.ts'
import type { ShardLink } from '../../link/index.ts'
import {
  type ScatterHandler,
  ScatterFanout,
  type ScatterResult,
  type ScatterOptions,
} from '../fanout/index.ts'
import { RouteCourier, type RouteListener } from '../courier/index.ts'
import { RouteExchange, type RouteHandler } from '../exchange/index.ts'
import { RouteOwners } from '../owners/index.ts'
import type { RouteTally } from '../tally/index.ts'
import { RouteWire } from '../wire/index.ts'
import type { ShardMap } from '../../map/index.ts'
import type { ShardSlots } from '../../slots/index.ts'

/**
 * Per-call overrides for ShardRouter.ask
 */
export type ShardRouteOptions = {
  /**
   * Request timeout in milliseconds
   */
  readonly timeout?: number

  /**
   * Retry attempts after a moved reply
   */
  readonly retries?: number
}

/**
 * Settings for ShardRouter
 */
export type ShardRouterOptions = {
  /**
   * Inter-shard transport link
   */
  readonly link: ShardLink

  /**
   * Dynamic slot ownership table, mutually exclusive with shards
   */
  readonly slots?: ShardSlots

  /**
   * Static shard hash map, mutually exclusive with slots
   */
  readonly shards?: ShardMap

  /**
   * Prefix prepended to internal link topics, netify:route: by default
   */
  readonly topicPrefix?: string

  /**
   * Default retry attempts after a moved reply, 1 by default
   */
  readonly retries?: number

  /**
   * Milliseconds waited before retrying without a known target, 25 by default
   */
  readonly retryDelay?: number

  /**
   * Default request timeout in milliseconds
   */
  readonly timeout?: number

  /**
   * Hears about dropped or failed routed messages, the console by default
   */
  readonly logger?: Logger
}

/**
 * Counts since a router was made
 */
export type ShardRouterStats = {
  /**
   * Requests asked here
   */
  readonly asked: number

  /**
   * Requests handled here
   */
  readonly answered: number

  /**
   * Extra tries after a key moved or had no owner
   */
  readonly retries: number

  /**
   * Requests and scattered parts that failed
   */
  readonly failures: number

  /**
   * Messages sent towards their owner
   */
  readonly sent: number

  /**
   * Messages delivered to a listener here
   */
  readonly received: number

  /**
   * Messages with nowhere to go
   */
  readonly dropped: number

  /**
   * Messages waiting for a slot that's moving
   */
  readonly held: number

  /**
   * Calls that went out to every shard
   */
  readonly scattered: number
}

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
   * Looks up who owns a key
   */
  private readonly owners: RouteOwners

  /**
   * Routed fire-and-forget coordinator
   */
  private readonly courier: RouteCourier

  /**
   * Keeps count of what goes through
   */
  private readonly tally: RouteTally

  /**
   * Whether the router has detached from the link
   */
  private closed: boolean

  /**
   * @param options validated router configuration
   */
  private constructor(options: ShardRouterOptions) {
    this.link = options.link
    this.tally = {
      asked: 0,
      answered: 0,
      retries: 0,
      failures: 0,
      sent: 0,
      received: 0,
      dropped: 0,
      scattered: 0,
    }

    this.wire = new RouteWire(
      options.topicPrefix ?? ShardRouter.defaultTopicPrefix,
    )
    this.owners = new RouteOwners(options)
    this.exchange = new RouteExchange(
      options,
      this.wire,
      this.owners,
      this.tally,
      options.retries ?? ShardRouter.defaultRetries,
      options.retryDelay ?? ShardRouter.defaultRetryDelay,
    )
    this.fanout = new ScatterFanout(
      this.link,
      this.wire,
      this.tally,
      options.timeout ?? null,
    )
    this.courier = new RouteCourier(
      this.link,
      this.wire,
      this.owners,
      this.tally,
      options.logger ?? new ConsoleLogger(),
    )
    this.closed = false
  }

  /**
   * Builds a router attached to a link and ownership table
   * @param options link, slots or shards, and retry settings
   */
  public static of(options: ShardRouterOptions): ShardRouter {
    const reason = ShardRouter.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const router = new ShardRouter(options)
    News.shared.router(router)
    return router
  }

  /**
   * Whether it still routes
   */
  public get isOpen(): boolean {
    return !this.closed && this.link.isOpen
  }

  /**
   * Counts since the router was made
   */
  public get stats(): ShardRouterStats {
    return { ...this.tally, held: this.courier.waiting }
  }

  /**
   * Shard holding a key, or null
   * @param key routing key
   */
  public ownerOf(key: string | number): number | null {
    return this.owners.ownerOf(key)
  }

  /**
   * Whether this shard holds a key
   * @param key routing key
   */
  public owns(key: string | number): boolean {
    return this.owners.owns(key)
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

    this.courier.register(topic, listener as RouteListener)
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
    this.tally.asked += 1
    try {
      return await this.exchange.ask<R>(key, topic, data, options)
    } catch (error) {
      this.tally.failures += 1
      throw error
    }
  }

  /**
   * Sends a fire-and-forget message to the shard owning a key
   * @param key routing key
   * @param topic routed topic name
   * @param data message payload
   */
  public send(key: string | number, topic: string, data: unknown): boolean {
    if (this.closed) throw new Error('Router is closed')

    const isSent = this.courier.send(key, topic, data)
    if (isSent) this.tally.sent += 1
    else this.tally.dropped += 1

    return isSent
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

    this.tally.scattered += 1
    return await this.fanout.run<R>(topic, data, options)
  }

  /**
   * Detaches all handlers and listeners registered on the link
   */
  public close(): void {
    if (this.closed) return

    this.closed = true
    this.exchange.close()
    this.courier.close()
    this.fanout.close()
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
