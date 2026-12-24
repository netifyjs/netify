import { NoHandlerError } from '../../link/error/absent/index.ts'
import type { ShardLink } from '../../link/index.ts'
import type { RouteTally } from '../tally/index.ts'
import { RouteWire } from '../wire/index.ts'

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
 * Coordinates scatter-gather handlers and parallel fan-out across cluster shards
 * @class
 */
export class ScatterFanout {
  /**
   * Inter-shard transport link
   */
  private readonly link: ShardLink

  /**
   * Topic formatting and timeout helper
   */
  private readonly wire: RouteWire

  /**
   * Keeps count of what goes through
   */
  private readonly tally: RouteTally

  /**
   * Default per-shard timeout in milliseconds, or null
   */
  private readonly defaultTimeout: number | null

  /**
   * Local handlers for scatter calls
   */
  private readonly handlers: Map<string, ScatterHandler>

  /**
   * @param link inter-shard transport link
   * @param wire topic formatting and timeout helper
   * @param tally keeps count of what goes through
   * @param defaultTimeout default per-shard timeout in milliseconds, or null
   */
  public constructor(
    link: ShardLink,
    wire: RouteWire,
    tally: RouteTally,
    defaultTimeout: number | null,
  ) {
    this.link = link
    this.wire = wire
    this.tally = tally
    this.defaultTimeout = defaultTimeout
    this.handlers = new Map<string, ScatterHandler>()
  }

  /**
   * Registers a handler for scatter-gather calls on one topic
   * @param topic scatter topic name
   * @param handler computes this shard's contribution
   */
  public register<T, R>(topic: string, handler: ScatterHandler<T, R>): void {
    const typed = handler as ScatterHandler
    this.handlers.set(topic, typed)
    this.link.handle(
      this.wire.scatterTopic(topic),
      (data: unknown, from: number): unknown => typed(data, from),
    )
  }

  /**
   * Fans out a request in parallel across cluster shards and collects every result
   * @param topic scatter topic name
   * @param data request payload
   * @param options timeout and local inclusion toggle
   */
  public async run<R>(
    topic: string,
    data: unknown,
    options?: ScatterOptions,
  ): Promise<readonly ScatterResult<R>[]> {
    const timeout = options?.timeout ?? this.defaultTimeout
    if (
      timeout !== null &&
      (!Number.isFinite(timeout) ||
        timeout <= 0 ||
        timeout > RouteWire.maxDelay)
    ) {
      throw new RangeError('Timeout is invalid')
    }

    const includeSelf = options?.includeSelf ?? true
    const targets = includeSelf
      ? this.link.members.ids
      : this.link.members.ids.filter(
          (shard: number): boolean => shard !== this.link.id,
        )

    return await Promise.all<ScatterResult<R>>(
      targets.map((shard: number): Promise<ScatterResult<R>> =>
        this.scatterOne<R>(shard, topic, data, timeout),
      ),
    )
  }

  /**
   * Detaches all scatter handlers registered on the link
   */
  public close(): void {
    for (const topic of this.handlers.keys()) {
      this.link.unhandle(this.wire.scatterTopic(topic))
    }

    this.handlers.clear()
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
        const handler = this.handlers.get(topic)
        if (handler === undefined) throw new NoHandlerError()

        const pending = Promise.resolve<R>(
          handler(data, this.link.id) as R | Promise<R>,
        )
        value =
          timeout === null
            ? await pending
            : await RouteWire.withTimeout<R>(pending, timeout)
      } else {
        value = await this.link.request<R>(
          shard,
          this.wire.scatterTopic(topic),
          data,
          timeout ?? undefined,
        )
      }

      return ScatterFanout.success<R>(shard, value)
    } catch (cause) {
      this.tally.failures += 1
      return ScatterFanout.failure(
        shard,
        cause instanceof Error ? cause : new Error('Scatter failed', { cause }),
      )
    }
  }

  /**
   * Builds a successful scatter outcome
   * @param shard answering shard id
   * @param value handler result
   */
  private static success<R>(shard: number, value: R): ScatterResult<R> {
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
  private static failure(shard: number, error: Error): ScatterResult<never> {
    return {
      shard,
      ok: false,
      error,
    }
  }
}
