import type { Logger } from '../../../logger/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type { ShardMessage } from '../../envelope/index.ts'
import { LinkBatch } from '../batch/index.ts'
import { NoHandlerError } from '../error/absent/index.ts'
import { ShardDownError } from '../error/down/index.ts'
import { ShardStoppedError } from '../error/stopped/index.ts'
import type { Expiring } from '../expiring/index.ts'
import { ExpiryLane } from '../lane/index.ts'
import type { ShardListener } from '../listener/index.ts'
import type { ShardResponder } from '../responder/index.ts'
import type { LinkTally } from '../tally/index.ts'

/**
 * A request waiting for its reply
 */
type Waiting = Expiring & {
  /**
   * Settles the request
   */
  readonly resolvers: PromiseWithResolvers<unknown>

  /**
   * Shard it went to
   */
  readonly shard: number
}

/**
 * Correlates inter-shard requests, replies, listeners and timeouts
 * @class
 */
export class LinkRpc {
  /**
   * Marks a failed dial with nothing listening at the shard's address
   */
  public static readonly stopped: string = 'Shard is not running'

  /**
   * Reason given for a shard that can't be reached
   */
  public static readonly down: string = 'Shard is down'

  /**
   * This shard
   */
  private readonly id: number

  /**
   * Request timeout in milliseconds
   */
  private readonly timeout: number

  /**
   * Hears about listeners that threw and batches that made no sense
   */
  private readonly logger: Logger

  /**
   * Running totals
   */
  private readonly tally: LinkTally

  /**
   * Checks whether the link is closed
   */
  private readonly isClosed: () => boolean

  /**
   * Queues an outgoing envelope
   */
  private readonly post: (message: ShardMessage) => boolean

  /**
   * Listeners by topic
   */
  private readonly listeners: Map<string, ShardListener>

  /**
   * Responders by topic
   */
  private readonly responders: Map<string, ShardResponder>

  /**
   * Requests with the usual timeout, by id
   */
  private readonly lane: ExpiryLane<number, Waiting>

  /**
   * Requests with a timeout of their own, by timeout
   */
  private readonly lanes: Map<number, ExpiryLane<number, Waiting>>

  /**
   * Where each request with a timeout of its own waits, by id
   */
  private readonly detours: Map<number, ExpiryLane<number, Waiting>>

  /**
   * Last request id used
   */
  private nextId: number

  /**
   * @param id this shard
   * @param timeout request timeout in milliseconds
   * @param logger hears about failed listeners and bad batches
   * @param tally shared counters
   * @param isClosed checks whether the link closed
   * @param post queues an outgoing envelope
   */
  public constructor(
    id: number,
    timeout: number,
    logger: Logger,
    tally: LinkTally,
    isClosed: () => boolean,
    post: (message: ShardMessage) => boolean,
  ) {
    this.id = id
    this.timeout = timeout
    this.logger = logger
    this.tally = tally
    this.isClosed = isClosed
    this.post = post
    this.listeners = new Map<string, ShardListener>()
    this.responders = new Map<string, ShardResponder>()
    this.lane = new ExpiryLane<number, Waiting>(
      timeout,
      (_id: number, waiting: Waiting): void => {
        this.expire(waiting)
      },
    )
    this.lanes = new Map<number, ExpiryLane<number, Waiting>>()
    this.detours = new Map<number, ExpiryLane<number, Waiting>>()
    this.nextId = 0
  }

  /**
   * Listens on a topic, replacing any listener before it
   * @param topic the topic
   * @param listener gets the data and the sending shard
   */
  public on(topic: string, listener: ShardListener): void {
    this.listeners.set(topic, listener)
  }

  /**
   * Whether a topic has a listener
   * @param topic name to look up
   */
  public listens(topic: string): boolean {
    return this.listeners.has(topic)
  }

  /**
   * Stops listening on a topic
   * @param topic the topic
   */
  public off(topic: string): void {
    this.listeners.delete(topic)
  }

  /**
   * Answers requests on a topic, replacing any responder before it
   * @param topic the topic
   * @param responder returns the reply or a promise of it
   */
  public handle(topic: string, responder: ShardResponder): void {
    this.responders.set(topic, responder)
  }

  /**
   * Stops answering requests on a topic
   * @param topic the topic
   */
  public unhandle(topic: string): void {
    this.responders.delete(topic)
  }

  /**
   * Asks one shard something and waits for its reply
   * @param shard the target
   * @param topic the topic
   * @param data anything structured clone can copy
   * @param timeout milliseconds to wait for the reply
   */
  public request<T>(
    shard: number,
    topic: string,
    data: unknown,
    timeout: number = this.timeout,
  ): Promise<T> {
    const id = ++this.nextId
    this.tally.requests += 1
    const resolvers = Promise.withResolvers<unknown>()
    const lane = timeout === this.timeout ? this.lane : this.detour(id, timeout)
    lane.add(id, { resolvers, shard, at: lane.expiry() })

    this.post({
      kind: 'request',
      from: this.id,
      to: shard,
      topic,
      id,
      data,
      error: null,
    })
    return resolvers.promise as Promise<T>
  }

  /**
   * Handles a message that came in from another shard
   * @param message what was decoded
   */
  public deliver(message: ShardMessage): void {
    if (this.isClosed()) return
    this.tally.received += 1

    switch (message.kind) {
      case 'send':
        this.hear(message)
        return
      case 'request':
        void this.answer(message)
        return
      case 'reply':
        this.settle(message.id, message.data, LinkRpc.refusal(message.error))
    }
  }

  /**
   * Reads a batch of messages out of a frame, or null
   * @param body the frame without its kind
   * @param isFlat whether the messages were laid out flat
   */
  public batchOf(
    body: Uint8Array,
    isFlat: boolean,
  ): readonly ShardMessage[] | null {
    let batch: unknown
    try {
      batch = Runtime.current.deserialize(body)
    } catch (error) {
      this.logger.warn({ err: error }, 'Shard batch is invalid')
      return null
    }

    const messages = isFlat
      ? (LinkBatch.gather(batch)?.messages ?? null)
      : LinkRpc.isBatch(batch)
        ? batch
        : null
    if (messages !== null) return messages

    this.logger.warn({}, 'Shard batch is invalid')
    return null
  }

  /**
   * Rejects one pending request by id
   * @param id request id
   * @param reason failure message
   */
  public failRequest(id: number, reason: string): void {
    this.settle(id, null, LinkRpc.failure(reason))
  }

  /**
   * Rejects every pending request waiting on a lost shard
   * @param shard the lost shard
   * @param reason failure message
   */
  public failShard(shard: number, reason: string): void {
    for (const lane of [this.lane, ...this.lanes.values()]) {
      for (const [id, waiting] of lane.all()) {
        if (waiting.shard !== shard) continue
        this.settle(id, null, LinkRpc.failure(reason))
      }
    }
  }

  /**
   * Fails every waiting request and stops the timers
   */
  public close(): void {
    for (const lane of [this.lane, ...this.lanes.values()]) {
      for (const [id] of lane.all()) {
        this.settle(id, null, new Error('Link is closed'))
      }

      lane.close()
    }

    this.lanes.clear()
  }

  /**
   * Whether something decoded is a list of messages
   * @param value what came out of the frame
   */
  private static isBatch(value: unknown): value is ShardMessage[] {
    if (!Array.isArray(value)) return false

    for (const item of value) {
      if (!LinkRpc.isMessage(item)) return false
    }

    return true
  }

  /**
   * Whether something decoded looks like a message
   * @param value one entry of a batch
   */
  private static isMessage(value: unknown): value is ShardMessage {
    if (typeof value !== 'object' || value === null) return false
    if (!('kind' in value && 'from' in value && 'to' in value)) return false
    if (!('topic' in value && 'id' in value && 'error' in value)) return false

    const kind = value.kind
    return (
      (kind === 'send' || kind === 'request' || kind === 'reply') &&
      Number.isInteger(value.from) &&
      Number.isInteger(value.to) &&
      Number.isInteger(value.id) &&
      typeof value.topic === 'string' &&
      (value.error === null || typeof value.error === 'string')
    )
  }

  /**
   * Runs a topic's listener, logging whatever it throws
   * @param message what came in
   */
  private hear(message: ShardMessage): void {
    try {
      this.listeners.get(message.topic)?.(message.data, message.from)
    } catch (error) {
      this.logger.warn(
        { err: error, topic: message.topic, from: message.from },
        'Shard listener failed',
      )
    }
  }

  /**
   * The lane for a request with a timeout of its own
   * @param id the request id
   * @param timeout milliseconds to wait for the reply
   */
  private detour(id: number, timeout: number): ExpiryLane<number, Waiting> {
    const known = this.lanes.get(timeout)
    if (known !== undefined) {
      this.detours.set(id, known)
      return known
    }

    const lane = new ExpiryLane<number, Waiting>(
      timeout,
      (late: number, waiting: Waiting): void => {
        this.detours.delete(late)
        this.expire(waiting)
      },
      (): void => {
        this.lanes.delete(timeout)
      },
    )
    this.lanes.set(timeout, lane)
    this.detours.set(id, lane)
    return lane
  }

  /**
   * Fails a request that got no reply in time
   * @param waiting the request
   */
  private expire(waiting: Waiting): void {
    this.tally.failures += 1
    waiting.resolvers.reject(new Error('Request timed out'))
  }

  /**
   * Runs the responder for a request and sends the reply back
   * @param request the request
   */
  private async answer(request: ShardMessage): Promise<void> {
    const responder = this.responders.get(request.topic)
    if (responder === undefined) {
      this.reply(request, null, NoHandlerError.text)
      return
    }

    try {
      const data: unknown = await responder(request.data, request.from)
      this.reply(request, data, null)
    } catch (cause) {
      this.reply(
        request,
        null,
        cause instanceof Error ? cause.message : 'Request failed',
      )
    }
  }

  /**
   * Sends a reply unless the link closed meanwhile
   * @param request what it answers
   * @param data the reply
   * @param error why it failed, or null
   */
  private reply(
    request: ShardMessage,
    data: unknown,
    error: string | null,
  ): void {
    if (this.isClosed()) return

    this.post({
      kind: 'reply',
      from: this.id,
      to: request.from,
      topic: request.topic,
      id: request.id,
      data,
      error,
    })
  }

  /**
   * Resolves or rejects a waiting request
   * @param id the request id
   * @param data the reply
   * @param error why it failed, or null
   */
  private settle(id: number, data: unknown, error: Error | null): void {
    const lane =
      this.detours.size === 0 ? this.lane : (this.detours.get(id) ?? this.lane)
    const waiting = lane.get(id)
    if (waiting === undefined) return

    lane.delete(id)
    if (lane !== this.lane) this.detours.delete(id)
    if (error === null) {
      waiting.resolvers.resolve(data)
      return
    }

    this.tally.failures += 1
    waiting.resolvers.reject(error)
  }

  /**
   * The error for a request that never got through
   * @param reason failure message
   */
  private static failure(reason: string): Error {
    if (reason === LinkRpc.stopped) return new ShardStoppedError()
    if (reason === LinkRpc.down) return new ShardDownError()

    return new Error(reason)
  }

  /**
   * The error another shard replied with, or null
   * @param text what the reply said
   */
  private static refusal(text: string | null): Error | null {
    if (text === null) return null

    return text === NoHandlerError.text ? new NoHandlerError() : new Error(text)
  }
}
