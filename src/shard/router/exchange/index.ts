import { NoHandlerError } from '../../link/error/absent/index.ts'
import type { ShardLink } from '../../link/index.ts'
import type {
  ShardRouteOptions,
  ShardRouterOptions,
} from '../dispatch/index.ts'
import type { RouteOwners } from '../owners/index.ts'
import type { RouteReply } from '../reply/index.ts'
import type { RouteTally } from '../tally/index.ts'
import { RouteWire } from '../wire/index.ts'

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
 * Coordinates key-routed request handlers and retrying RPC dispatch across shards
 * @class
 */
export class RouteExchange {
  /**
   * Inter-shard transport link
   */
  private readonly link: ShardLink

  /**
   * Looks up who owns a key
   */
  private readonly owners: RouteOwners

  /**
   * Topic formatting and wire envelope helper
   */
  private readonly wire: RouteWire

  /**
   * Keeps count of what goes through
   */
  private readonly tally: RouteTally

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
   * @param owners looks up who owns a key
   * @param tally keeps count of what goes through
   * @param retries default retry count on slot migration
   * @param retryDelay milliseconds waited before retrying without a hint
   */
  public constructor(
    options: ShardRouterOptions,
    wire: RouteWire,
    owners: RouteOwners,
    tally: RouteTally,
    retries: number,
    retryDelay: number,
  ) {
    this.link = options.link
    this.wire = wire
    this.owners = owners
    this.tally = tally
    this.retries = retries
    this.retryDelay = retryDelay
    this.timeout = options.timeout ?? null
    this.handlers = new Map<string, RouteHandler>()
    this.closed = false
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
        if (this.owners.isAway(key)) {
          await this.owners.settled(key, null)
          const owner = this.owners.ownerOf(key)
          if (this.owners.isAway(key)) return RouteWire.movedReply(owner)
        }

        this.tally.answered += 1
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
      if (attempt > 0) this.tally.retries += 1
      if (this.owners.isAway(key)) {
        await this.owners.settled(key, RouteWire.remainingMs(deadline))
        this.ensureOpen()
      }

      const owner: number | null = hintedOwner ?? this.owners.ownerOf(key)
      hintedOwner = null

      if (owner === null) {
        if (attempt === maxRetries) throw new Error('Owner is unknown')

        await this.pauseBeforeRetry(deadline)
        this.ensureOpen()

        continue
      }

      const remaining = RouteWire.remainingMs(deadline)
      if (owner === this.link.id) {
        if (this.owners.isAway(key)) {
          if (attempt === maxRetries) throw new Error('Key has moved')

          await this.pauseBeforeRetry(deadline)
          this.ensureOpen()

          continue
        }

        const handler = this.handlers.get(topic)
        if (handler === undefined) throw new NoHandlerError()

        this.tally.answered += 1
        const pending = Promise.resolve<R>(
          handler(data, this.link.id, keyText) as R | Promise<R>,
        )
        return remaining === null
          ? await pending
          : await RouteWire.withTimeout<R>(pending, remaining)
      }

      const raw: unknown = await this.link.request<unknown>(
        owner,
        this.wire.askTopic(topic),
        [key, data],
        RouteExchange.allowance(timeout, remaining),
      )

      const reply: RouteReply<R> | null = RouteWire.parseReply<R>(raw)
      if (reply === null) throw new Error('Route reply is invalid')
      if (reply.ok) return reply.value
      this.ensureOpen()
      if (attempt === maxRetries) throw new Error('Key has moved')

      if (
        reply.owner !== null &&
        reply.owner !== owner &&
        this.link.members.has(reply.owner)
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
   * Milliseconds one try gets, or undefined for the link's own timeout
   * @param timeout what the caller allowed in all, or null
   * @param remaining milliseconds left of it, or null
   */
  private static allowance(
    timeout: number | null,
    remaining: number | null,
  ): number | undefined {
    if (timeout === null || remaining === null) return undefined

    return timeout - remaining < 1 ? timeout : Math.ceil(remaining)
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
