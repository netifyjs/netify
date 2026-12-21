import { Runtime } from '../../../runtime/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import { ShardDownError } from '../error/down/index.ts'
import type { LinkTally } from '../tally/index.ts'

/**
 * A handed off player nobody has claimed yet
 */
type Departure = {
  /**
   * Their state as it was at the handoff
   */
  readonly bytes: Uint8Array

  /**
   * The only shard allowed to take them
   */
  readonly shard: number

  /**
   * The process that took them, or null
   */
  taker: string | null

  /**
   * Drops them if nobody claims in time
   */
  readonly timer: RuntimeTimeout
}

/**
 * What a new shard sends to take a player
 */
type Claim = {
  /**
   * From handoff
   */
  readonly token: string

  /**
   * The process asking
   */
  readonly instance: string
}

/**
 * Manages player handoff, claim, recall and drain across shards
 * @class
 */
export class LinkHandoff {
  /**
   * Topic a new shard takes a handed off player on
   */
  public static readonly claimTopic: string = 'netify:claim'

  /**
   * Topic a new shard confirms a player's arrival on
   */
  public static readonly settledTopic: string = 'netify:settled'

  /**
   * Topic a shard names its process on
   */
  public static readonly instanceTopic: string = 'netify:instance'

  /**
   * Milliseconds between tries at a shard that's restarting
   */
  private static readonly retryDelay: number = 50

  /**
   * Bytes kept free for the envelope around a handed off player
   */
  private static readonly envelopeSize: number = 512

  /**
   * This shard
   */
  private readonly id: number

  /**
   * Names this process, new on every start
   */
  private readonly instance: string

  /**
   * Request timeout in milliseconds
   */
  private readonly timeout: number

  /**
   * Handoff timeout in milliseconds
   */
  private readonly handoffTimeout: number

  /**
   * Biggest message in bytes
   */
  private readonly maxMessageSize: number

  /**
   * Running totals
   */
  private readonly tally: LinkTally

  /**
   * Checks whether a shard belongs to the cluster
   */
  private readonly hasShard: (shard: number) => boolean

  /**
   * Checks whether the link is closed
   */
  private readonly isClosed: () => boolean

  /**
   * Sends a request to another shard
   */
  private readonly request: <T>(
    shard: number,
    topic: string,
    data: unknown,
  ) => Promise<T>

  /**
   * Sends a message to another shard
   */
  private readonly send: (
    shard: number,
    topic: string,
    data: unknown,
  ) => boolean

  /**
   * Players sent away and not claimed yet, by token
   */
  private readonly departures: Map<string, Departure>

  /**
   * Settles drain, or null
   */
  private idle: PromiseWithResolvers<undefined> | null

  /**
   * @param id this shard
   * @param instance names this process
   * @param timeout request timeout in milliseconds
   * @param handoffTimeout handoff timeout in milliseconds
   * @param maxMessageSize biggest message in bytes
   * @param tally shared counters
   * @param hasShard checks whether a shard is known
   * @param isClosed checks whether the link closed
   * @param request sends an inter-shard request
   * @param send sends an inter-shard message
   */
  public constructor(
    id: number,
    instance: string,
    timeout: number,
    handoffTimeout: number,
    maxMessageSize: number,
    tally: LinkTally,
    hasShard: (shard: number) => boolean,
    isClosed: () => boolean,
    request: <T>(shard: number, topic: string, data: unknown) => Promise<T>,
    send: (shard: number, topic: string, data: unknown) => boolean,
  ) {
    this.id = id
    this.instance = instance
    this.timeout = timeout
    this.handoffTimeout = handoffTimeout
    this.maxMessageSize = maxMessageSize
    this.tally = tally
    this.hasShard = hasShard
    this.isClosed = isClosed
    this.request = request
    this.send = send
    this.departures = new Map<string, Departure>()
    this.idle = null
  }

  /**
   * Handed off players still here
   */
  public get departingCount(): number {
    return this.departures.size
  }

  /**
   * Keeps a player's state for another shard to claim and returns their token
   * @param shard the new shard
   * @param state anything structured clone can copy
   */
  public handoff(shard: number, state: unknown): string {
    const bytes = this.pack(state)
    const token = `${String(this.id)}.${crypto.randomUUID()}`
    const timer = setTimeout((): void => {
      this.tally.expired += 1
      this.forget(token)
    }, this.handoffTimeout)
    timer.unref()

    this.tally.handoffs += 1
    this.departures.set(token, { bytes, shard, taker: null, timer })
    return token
  }

  /**
   * Takes a handed off player from their old shard, or null
   * @param token from handoff
   */
  public async claim<T>(token: string): Promise<T | null> {
    const from = Number.parseInt(token, 10)
    if (!Number.isInteger(from) || !this.hasShard(from)) return null

    const claim: Claim = { token, instance: this.instance }
    const bytes = await this.request<Uint8Array | null>(
      from,
      LinkHandoff.claimTopic,
      claim,
    )
    if (bytes === null) return null

    if (!this.isClosed()) this.send(from, LinkHandoff.settledTopic, token)
    return Runtime.current.deserialize(bytes) as T
  }

  /**
   * Takes back a player who never arrived, or null
   * @param token from handoff
   */
  public async recall<T>(token: string): Promise<T | null> {
    const departure = this.departures.get(token)
    if (departure === undefined) return null

    if (departure.taker !== null) {
      const gone = await this.replaced(departure.shard, departure.taker)
      if (!gone || this.departures.get(token) !== departure) return null
    }

    this.forget(token)
    this.tally.recalled += 1
    return Runtime.current.deserialize(departure.bytes) as T
  }

  /**
   * Waits for every handoff to leave
   */
  public drain(): Promise<void> {
    if (this.departures.size === 0) return Promise.resolve()

    this.idle ??= Promise.withResolvers<undefined>()
    return this.idle.promise
  }

  /**
   * Lends a player to the shard they were sent to, or null
   * @param raw the token and who's asking
   * @param from the shard asking
   */
  public take(raw: unknown, from: number): Uint8Array | null {
    const claim = raw as Claim
    const departure = this.departures.get(claim.token)
    if (departure?.shard !== from || departure.taker !== null) return null

    departure.taker = claim.instance
    return departure.bytes
  }

  /**
   * Lets go of a player their new shard confirmed
   * @param token from handoff
   * @param from the shard confirming
   */
  public settled(token: string, from: number): void {
    const departure = this.departures.get(token)
    if (departure?.shard !== from || departure.taker === null) return

    this.tally.claimed += 1
    this.forget(token)
  }

  /**
   * Drops every pending departure and settles drain
   */
  public close(): void {
    for (const token of [...this.departures.keys()]) this.forget(token)
  }

  /**
   * Copies a player's state into bytes
   * @param state anything structured clone can copy
   */
  private pack(state: unknown): Uint8Array {
    let bytes: Uint8Array
    try {
      bytes = Runtime.current.serialize(state)
    } catch (cause) {
      throw new Error('State is invalid', { cause })
    }

    if (bytes.length > this.maxMessageSize - LinkHandoff.envelopeSize) {
      throw new RangeError('State is too large')
    }

    return bytes
  }

  /**
   * True if a different process answers for a shard
   * @param shard the shard
   * @param instance the process that was there
   */
  private async replaced(shard: number, instance: string): Promise<boolean> {
    const deadline = performance.now() + this.timeout

    for (;;) {
      try {
        const current = await this.request<string>(
          shard,
          LinkHandoff.instanceTopic,
          null,
        )
        return current !== instance
      } catch (error) {
        const down = error instanceof ShardDownError
        if (!down || performance.now() >= deadline) throw error
      }

      await Runtime.current.sleep(LinkHandoff.retryDelay)
    }
  }

  /**
   * Drops a departure and settles drain after the last one
   * @param token from handoff
   */
  private forget(token: string): void {
    const departure = this.departures.get(token)
    if (departure === undefined) return

    clearTimeout(departure.timer)
    this.departures.delete(token)
    if (this.departures.size > 0) return

    this.idle?.resolve(undefined)
    this.idle = null
  }
}
