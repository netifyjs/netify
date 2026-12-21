import { NoHandlerError } from '../../link/error/absent/index.ts'
import type { ShardLink } from '../../link/index.ts'
import type { ShardMap } from '../../map/index.ts'
import type { ShardSlots } from '../../slots/owners/index.ts'
import type { ShardRouteOptions } from '../call/index.ts'
import type { RouteHandler } from '../handler/index.ts'
import type { ShardRouterOptions } from '../options/index.ts'
import type { RouteReply } from '../reply/index.ts'
import { RouteWire } from '../wire/index.ts'

/**
 * Coordinates key-routed request handlers and retrying RPC dispatch across shards
 * @class
 */
export class RouteExchange {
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
   * Topic formatting and wire envelope helper
   */
  private readonly wire: RouteWire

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
  private readonly handlers: Map<string, RouteHandler>

  /**
   * Whether the router has detached from the link
   */
  private closed: boolean

  /**
   * @param options validated router configuration
   * @param wire topic formatting and wire envelope helper
   * @param retries default retry count on slot migration
   * @param retryDelay milliseconds waited before retrying without a hint
   */
  public constructor(
    options: ShardRouterOptions,
    wire: RouteWire,
    retries: number,
    retryDelay: number,
  ) {
    this.link = options.link
    this.slots = options.slots ?? null
    this.shards = options.shards ?? null
    this.wire = wire
    this.retries = retries
    this.retryDelay = retryDelay
    this.timeout = options.timeout ?? null
    this.handlers = new Map<string, RouteHandler>()
    this.closed = false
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
  public register<T, R>(topic: string, handler: RouteHandler<T, R>): void {
    const typed = handler as RouteHandler
    this.handlers.set(topic, typed)
    this.link.handle(
      this.wire.askTopic(topic),
      async (payload: unknown, from: number): Promise<RouteReply<unknown>> => {
        const entry = RouteWire.unpackEntry(payload)
        if (entry === null) throw new Error('Route payload is invalid')

        const [key, data] = entry
        if (this.slots !== null && !this.owns(key)) {
          return RouteWire.movedReply(this.ownerOf(key))
        }

        const value = await typed(data, from, String(key))
        return RouteWire.handledReply<unknown>(value)
      },
    )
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
        timeout > RouteWire.maxDelay)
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

      const remaining = RouteWire.remainingMs(deadline)
      if (owner === this.link.id) {
        if (this.slots !== null && !this.owns(key)) {
          if (attempt === maxRetries) throw new Error('Key has moved')

          await this.pauseBeforeRetry(deadline)
          this.ensureOpen()

          continue
        }

        const handler = this.handlers.get(topic)
        if (handler === undefined) throw new NoHandlerError()

        const pending = Promise.resolve<R>(
          handler(data, this.link.id, keyText) as R | Promise<R>,
        )
        return remaining === null
          ? await pending
          : await RouteWire.withTimeout<R>(pending, remaining)
      }

      const pending: Promise<unknown> = this.link.request<unknown>(
        owner,
        this.wire.askTopic(topic),
        [key, data],
      )
      const raw: unknown =
        remaining === null
          ? await pending
          : await RouteWire.withTimeout<unknown>(pending, remaining)

      const reply: RouteReply<R> | null = RouteWire.parseReply<R>(raw)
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
   * Detaches all routed request handlers registered on the link
   */
  public close(): void {
    this.closed = true
    for (const topic of this.handlers.keys()) {
      this.link.unhandle(this.wire.askTopic(topic))
    }

    this.handlers.clear()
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
    const remaining = RouteWire.remainingMs(deadline)
    if (this.retryDelay === 0) return

    const delay =
      remaining === null
        ? this.retryDelay
        : Math.min(this.retryDelay, remaining)
    await RouteWire.sleep(delay)
    this.ensureOpen()
    if (deadline !== null && performance.now() >= deadline) {
      throw new Error('Request timed out')
    }
  }
}
