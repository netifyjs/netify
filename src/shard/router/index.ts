import type { ShardLink } from '../link/index.ts'
import type { ShardMap } from '../map/index.ts'
import type { ShardSlots } from '../slots/owners/index.ts'

/**
 * Handles a key-routed request on the owning shard
 * @param data request payload
 * @param from shard that sent the request
 * @param key string form of the routed key
 */
export type RouteHandler<T = unknown, R = unknown> = (
  data: T,
  from: number,
  key: string,
) => R | Promise<R>

/**
 * Handles a scatter request on one shard
 * @param data request payload
 * @param from shard that sent the scatter call
 */
export type ScatterHandler<T = unknown, R = unknown> = (
  data: T,
  from: number,
) => R | Promise<R>

/**
 * Receives a fire-and-forget key-routed message
 * @param data message payload
 * @param from shard that sent the message
 * @param key string form of the routed key
 */
type RouteListener<T = unknown> = (data: T, from: number, key: string) => void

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
}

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
 * Per-call settings for ShardRouter.scatter
 */
export type ScatterOptions = {
  /**
   * Per-shard timeout in milliseconds
   */
  readonly timeout?: number

  /**
   * Whether to invoke this shard's local handler, true by default
   */
  readonly includeSelf?: boolean
}

/**
 * Outcome from one shard in a scatter call
 */
export type ScatterResult<R> =
  | {
      /**
       * Shard that answered
       */
      readonly shard: number

      /**
       * Marks a successful reply
       */
      readonly ok: true

      /**
       * Value returned by the handler
       */
      readonly value: R
    }
  | {
      /**
       * Shard that failed
       */
      readonly shard: number

      /**
       * Marks a failed reply
       */
      readonly ok: false

      /**
       * Failure returned for this shard
       */
      readonly error: Error
    }

/**
 * Wire envelope distinguishing handler values from slot migration redirects
 */
type RouteReply<R> =
  | {
      /**
       * Marks a handled reply
       */
      readonly ok: true

      /**
       * Return value from the handler
       */
      readonly value: R
    }
  | {
      /**
       * Marks a redirect reply
       */
      readonly ok: false

      /**
       * Signals that ownership moved away from the contacted shard
       */
      readonly moved: true

      /**
       * Best known replacement owner, or null
       */
      readonly owner: number | null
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
   * Maximum delay accepted by setTimeout
   */
  private static readonly maxDelay: number = 2_147_483_647

  /**
   * Inter-shard transport link
   */
  private readonly link: ShardLink

  /**
   * Dynamic slot ownership table, or null
   */
  private readonly slots: ShardSlots | null

  /**
   * Static shard hash map, or null
   */
  private readonly shards: ShardMap | null

  /**
   * Prefix for internal link topics
   */
  private readonly topicPrefix: string

  /**
   * Default retry count for ask
   */
  private readonly retries: number

  /**
   * Milliseconds waited before retrying without a hint
   */
  private readonly retryDelay: number

  /**
   * Default timeout in milliseconds, or null
   */
  private readonly timeout: number | null

  /**
   * Local handlers for routed requests
   */
  private readonly askHandlers: Map<string, RouteHandler>

  /**
   * Local listeners for routed fire-and-forget messages
   */
  private readonly sendListeners: Map<string, RouteListener>

  /**
   * Local handlers for scatter calls
   */
  private readonly scatterHandlers: Map<string, ScatterHandler>

  /**
   * Whether the router has detached from the link
   */
  private closed: boolean

  /**
   * @param options validated router configuration
   */
  private constructor(options: ShardRouterOptions) {
    this.link = options.link
    this.slots = options.slots ?? null
    this.shards = options.shards ?? null
    this.topicPrefix = options.topicPrefix ?? ShardRouter.defaultTopicPrefix
    this.retries = options.retries ?? ShardRouter.defaultRetries
    this.retryDelay = options.retryDelay ?? ShardRouter.defaultRetryDelay
    this.timeout = options.timeout ?? null
    this.askHandlers = new Map<string, RouteHandler>()
    this.sendListeners = new Map<string, RouteListener>()
    this.scatterHandlers = new Map<string, ScatterHandler>()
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
    if (this.slots !== null) return this.slots.ownerOf(key)
    if (this.shards !== null) return this.shards.shardOf(key)

    return null
  }

  /**
   * Whether this shard currently owns a key
   * @param key routing key
   */
  public owns(key: string | number): boolean {
    return this.ownerOf(key) === this.link.id
  }

  /**
   * Registers a request handler for a routed topic
   * @param topic routed topic name
   * @param handler produces the reply for owned keys
   */
  public handle<T, R>(topic: string, handler: RouteHandler<T, R>): this {
    if (this.closed) throw new Error('Router is closed')
    if (topic.length === 0) throw new RangeError('Topic is empty')

    const typed = handler as RouteHandler
    this.askHandlers.set(topic, typed)
    this.link.handle(
      this.askTopic(topic),
      async (payload: unknown, from: number): Promise<RouteReply<unknown>> => {
        const entry = ShardRouter.unpackEntry(payload)
        if (entry === null) throw new Error('Route payload is invalid')

        const [key, data] = entry
        if (this.slots !== null && !this.owns(key)) {
          return ShardRouter.movedReply(this.ownerOf(key))
        }

        const value = await typed(data, from, String(key))
        return ShardRouter.handledReply<unknown>(value)
      },
    )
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
      this.sendTopic(topic),
      (payload: unknown, from: number): void => {
        const entry = ShardRouter.unpackEntry(payload)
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

    const typed = handler as ScatterHandler
    this.scatterHandlers.set(topic, typed)
    this.link.handle(
      this.scatterTopic(topic),
      (data: unknown, from: number): unknown => typed(data, from),
    )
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
    this.ensureOpen()

    const maxRetries = options?.retries ?? this.retries
    if (!Number.isInteger(maxRetries) || maxRetries < 0) {
      throw new RangeError('Retries is invalid')
    }

    const timeout = options?.timeout ?? this.timeout
    if (
      timeout !== null &&
      (!Number.isFinite(timeout) ||
        timeout <= 0 ||
        timeout > ShardRouter.maxDelay)
    ) {
      throw new RangeError('Timeout is invalid')
    }

    const deadline = timeout === null ? null : performance.now() + timeout
    const keyText = String(key)
    let hintedOwner: number | null = null

    for (let attempt = 0; attempt <= maxRetries; attempt++) {
      this.ensureOpen()

      const owner: number | null = hintedOwner ?? this.ownerOf(key)
      hintedOwner = null

      if (owner === null) {
        if (attempt === maxRetries) throw new Error('Owner is unknown')

        await this.pauseBeforeRetry(deadline)
        this.ensureOpen()

        continue
      }

      const remaining = ShardRouter.remainingMs(deadline)
      if (owner === this.link.id) {
        if (this.slots !== null && !this.owns(key)) {
          if (attempt === maxRetries) throw new Error('Key has moved')

          await this.pauseBeforeRetry(deadline)
          this.ensureOpen()

          continue
        }

        const handler = this.askHandlers.get(topic)
        if (handler === undefined) throw new Error('Topic has no handler')

        const pending = Promise.resolve<R>(
          handler(data, this.link.id, keyText) as R | Promise<R>,
        )
        return remaining === null
          ? await pending
          : await ShardRouter.withTimeout<R>(pending, remaining)
      }

      const pending: Promise<unknown> = this.link.request<unknown>(
        owner,
        this.askTopic(topic),
        [key, data],
      )
      const raw: unknown =
        remaining === null
          ? await pending
          : await ShardRouter.withTimeout<unknown>(pending, remaining)

      const reply: RouteReply<R> | null = ShardRouter.parseReply<R>(raw)
      if (reply === null) throw new Error('Route reply is invalid')
      if (reply.ok) return reply.value
      this.ensureOpen()
      if (attempt === maxRetries) throw new Error('Key has moved')

      if (
        reply.owner !== null &&
        reply.owner !== owner &&
        this.link.has(reply.owner)
      ) {
        hintedOwner = reply.owner
        continue
      }

      await this.pauseBeforeRetry(deadline)
      this.ensureOpen()
    }

    throw new Error('Key has moved')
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

    return this.link.send(owner, this.sendTopic(topic), [key, data])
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

    const timeout = options?.timeout ?? this.timeout
    if (
      timeout !== null &&
      (!Number.isFinite(timeout) ||
        timeout <= 0 ||
        timeout > ShardRouter.maxDelay)
    ) {
      throw new RangeError('Timeout is invalid')
    }

    const includeSelf = options?.includeSelf ?? true
    const targets = includeSelf
      ? this.link.members
      : this.link.members.filter(
          (shard: number): boolean => shard !== this.link.id,
        )

    return await Promise.all<ScatterResult<R>>(
      targets.map((shard: number): Promise<ScatterResult<R>> =>
        this.scatterOne<R>(shard, topic, data, timeout),
      ),
    )
  }

  /**
   * Detaches all handlers and listeners registered on the link
   */
  public close(): void {
    if (this.closed) return

    this.closed = true
    for (const topic of this.askHandlers.keys()) {
      this.link.unhandle(this.askTopic(topic))
    }

    for (const topic of this.sendListeners.keys()) {
      this.link.off(this.sendTopic(topic))
    }

    for (const topic of this.scatterHandlers.keys()) {
      this.link.unhandle(this.scatterTopic(topic))
    }

    this.askHandlers.clear()
    this.sendListeners.clear()
    this.scatterHandlers.clear()
  }

  /**
   * Runs one shard's portion of a scatter call and captures failures as results
   * @param shard target shard id
   * @param topic scatter topic name
   * @param data request payload
   * @param timeout per-shard timeout in milliseconds, or null
   */
  private async scatterOne<R>(
    shard: number,
    topic: string,
    data: unknown,
    timeout: number | null,
  ): Promise<ScatterResult<R>> {
    try {
      let value: R
      if (shard === this.link.id) {
        const handler = this.scatterHandlers.get(topic)
        if (handler === undefined) throw new Error('Topic has no handler')

        const pending = Promise.resolve<R>(
          handler(data, this.link.id) as R | Promise<R>,
        )
        value =
          timeout === null
            ? await pending
            : await ShardRouter.withTimeout<R>(pending, timeout)
      } else {
        const pending = this.link.request<R>(
          shard,
          this.scatterTopic(topic),
          data,
        )
        value =
          timeout === null
            ? await pending
            : await ShardRouter.withTimeout<R>(pending, timeout)
      }

      return ShardRouter.scatterSuccess<R>(shard, value)
    } catch (cause) {
      return ShardRouter.scatterFailure(
        shard,
        cause instanceof Error ? cause : new Error('Scatter failed', { cause }),
      )
    }
  }

  /**
   * Refuses work after close
   */
  private ensureOpen(): void {
    if (this.closed) throw new Error('Router is closed')
  }

  /**
   * Waits for retryDelay within the active deadline
   * @param deadline monotonic expiry timestamp, or null
   */
  private async pauseBeforeRetry(deadline: number | null): Promise<void> {
    const remaining = ShardRouter.remainingMs(deadline)
    if (this.retryDelay === 0) return

    const delay =
      remaining === null
        ? this.retryDelay
        : Math.min(this.retryDelay, remaining)
    await ShardRouter.sleep(delay)
    this.ensureOpen()
    if (deadline !== null && performance.now() >= deadline) {
      throw new Error('Request timed out')
    }
  }

  /**
   * Internal link topic for routed requests
   * @param topic user topic name
   */
  private askTopic(topic: string): string {
    return `${this.topicPrefix}ask:${topic}`
  }

  /**
   * Internal link topic for routed fire-and-forget messages
   * @param topic user topic name
   */
  private sendTopic(topic: string): string {
    return `${this.topicPrefix}send:${topic}`
  }

  /**
   * Internal link topic for scatter requests
   * @param topic user topic name
   */
  private scatterTopic(topic: string): string {
    return `${this.topicPrefix}scatter:${topic}`
  }

  /**
   * Builds a handled route reply
   * @param value handler result
   */
  private static handledReply<R>(value: R): RouteReply<R> {
    return {
      ok: true,
      value,
    }
  }

  /**
   * Builds a redirect reply for a moved key
   * @param owner best known replacement shard, or null
   */
  private static movedReply(owner: number | null): RouteReply<never> {
    return {
      ok: false,
      moved: true,
      owner,
    }
  }

  /**
   * Validates a raw remote route reply, or null
   * @param value untrusted response from ShardLink
   */
  private static parseReply<R>(value: unknown): RouteReply<R> | null {
    if (value === null || typeof value !== 'object') return null

    const prototype: unknown = Object.getPrototypeOf(value)
    if (prototype !== Object.prototype && prototype !== null) return null

    const record = value as Record<string, unknown>
    if (typeof record['ok'] !== 'boolean') return null

    if (record['ok']) {
      return ShardRouter.handledReply<R>(record['value'] as R)
    }

    if (record['moved'] !== true) return null

    const owner = record['owner']
    if (
      owner !== null &&
      (typeof owner !== 'number' || !Number.isInteger(owner) || owner < 0)
    ) {
      return null
    }

    return ShardRouter.movedReply(owner)
  }

  /**
   * Builds a successful scatter outcome
   * @param shard answering shard id
   * @param value handler result
   */
  private static scatterSuccess<R>(shard: number, value: R): ScatterResult<R> {
    return {
      shard,
      ok: true,
      value,
    }
  }

  /**
   * Builds a failed scatter outcome
   * @param shard failing shard id
   * @param error failure raised for this shard
   */
  private static scatterFailure(
    shard: number,
    error: Error,
  ): ScatterResult<never> {
    return {
      shard,
      ok: false,
      error,
    }
  }

  /**
   * Unpacks a wire [key, data] pair, or null
   * @param payload raw payload from ShardLink
   */
  private static unpackEntry(
    payload: unknown,
  ): readonly [string | number, unknown] | null {
    if (!Array.isArray(payload) || payload.length < 2) return null

    const key: unknown = payload[0]
    if (typeof key === 'string') return [key, payload[1]]
    if (typeof key === 'number' && Number.isFinite(key)) {
      return [key, payload[1]]
    }

    return null
  }

  /**
   * Remaining milliseconds before a deadline, or null
   * @param deadline monotonic expiry timestamp, or null
   */
  private static remainingMs(deadline: number | null): number | null {
    if (deadline === null) return null

    const remaining = deadline - performance.now()
    if (remaining <= 0) throw new Error('Request timed out')

    return remaining
  }

  /**
   * Races a promise against a timeout without leaving unhandled rejections
   * @param promise work to bound
   * @param timeout milliseconds allowed
   */
  private static withTimeout<T>(
    promise: Promise<T>,
    timeout: number,
  ): Promise<T> {
    const deadline = Promise.withResolvers<never>()
    const timer = setTimeout((): void => {
      deadline.reject(new Error('Request timed out'))
    }, timeout)
    timer.unref()

    void promise.catch((): undefined => undefined)
    return Promise.race<T>([promise, deadline.promise]).finally((): void => {
      clearTimeout(timer)
    })
  }

  /**
   * Resolves after the given milliseconds
   * @param milliseconds pause duration
   */
  private static sleep(milliseconds: number): Promise<void> {
    const waiting = Promise.withResolvers<undefined>()
    const timer = setTimeout((): void => {
      waiting.resolve(undefined)
    }, milliseconds)
    timer.unref()
    return waiting.promise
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
      retryDelay > ShardRouter.maxDelay
    ) {
      return 'Retry delay is invalid'
    }

    if (
      options.timeout !== undefined &&
      (!Number.isFinite(options.timeout) ||
        options.timeout <= 0 ||
        options.timeout > ShardRouter.maxDelay)
    ) {
      return 'Timeout is invalid'
    }

    return null
  }
}
