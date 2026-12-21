import type { RouteReply } from '../reply/index.ts'

/**
 * Formats internal link topics, parses wire envelopes and bounds request timing
 * @class
 */
export class RouteWire {
  /**
   * Maximum delay accepted by setTimeout
   */
  public static readonly maxDelay: number = 2_147_483_647

  /**
   * Prefix for internal link topics
   */
  private readonly topicPrefix: string

  /**
   * @param topicPrefix prefix prepended to internal link topics
   */
  public constructor(topicPrefix: string) {
    this.topicPrefix = topicPrefix
  }

  /**
   * Internal link topic for routed requests
   * @param topic user topic name
   */
  public askTopic(topic: string): string {
    return `${this.topicPrefix}ask:${topic}`
  }

  /**
   * Internal link topic for routed fire-and-forget messages
   * @param topic user topic name
   */
  public sendTopic(topic: string): string {
    return `${this.topicPrefix}send:${topic}`
  }

  /**
   * Internal link topic for scatter requests
   * @param topic user topic name
   */
  public scatterTopic(topic: string): string {
    return `${this.topicPrefix}scatter:${topic}`
  }

  /**
   * Builds a handled route reply
   * @param value handler result
   */
  public static handledReply<R>(value: R): RouteReply<R> {
    return {
      ok: true,
      value,
    }
  }

  /**
   * Builds a redirect reply for a moved key
   * @param owner best known replacement shard, or null
   */
  public static movedReply(owner: number | null): RouteReply<never> {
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
  public static parseReply<R>(value: unknown): RouteReply<R> | null {
    if (value === null || typeof value !== 'object') return null

    const prototype: unknown = Object.getPrototypeOf(value)
    if (prototype !== Object.prototype && prototype !== null) return null

    const record = value as Record<string, unknown>
    if (typeof record['ok'] !== 'boolean') return null

    if (record['ok']) {
      return RouteWire.handledReply<R>(record['value'] as R)
    }

    if (record['moved'] !== true) return null

    const owner = record['owner']
    if (
      owner !== null &&
      (typeof owner !== 'number' || !Number.isInteger(owner) || owner < 0)
    ) {
      return null
    }

    return RouteWire.movedReply(owner)
  }

  /**
   * Unpacks a wire key and data pair, or null
   * @param payload raw payload from ShardLink
   */
  public static unpackEntry(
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
   * First sender of a message that was passed on, or null
   * @param payload raw payload from ShardLink
   */
  public static senderOf(payload: unknown): number | null {
    const sender: unknown = Array.isArray(payload) ? payload[2] : null

    return typeof sender === 'number' && Number.isInteger(sender)
      ? sender
      : null
  }

  /**
   * Remaining milliseconds before a deadline, or null
   * @param deadline monotonic expiry timestamp, or null
   */
  public static remainingMs(deadline: number | null): number | null {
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
  public static withTimeout<T>(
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
   * Whether something settles within a time limit
   * @param work what to wait for
   * @param limit most milliseconds to wait
   */
  public static async within(
    work: Promise<unknown>,
    limit: number,
  ): Promise<boolean> {
    const late = Promise.withResolvers<boolean>()
    const timer = setTimeout((): void => {
      late.resolve(false)
    }, limit)
    timer.unref()

    try {
      return await Promise.race<boolean>([
        work.then((): boolean => true),
        late.promise,
      ])
    } finally {
      clearTimeout(timer)
    }
  }

  /**
   * Resolves after the given milliseconds
   * @param milliseconds pause duration
   */
  public static sleep(milliseconds: number): Promise<void> {
    const waiting = Promise.withResolvers<undefined>()
    const timer = setTimeout((): void => {
      waiting.resolve(undefined)
    }, milliseconds)
    timer.unref()
    return waiting.promise
  }
}
