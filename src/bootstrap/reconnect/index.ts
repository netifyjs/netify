import type { Bootstrap, ConnectOptions } from '../client/index.ts'
import {
  AttributeKey,
  AttributeMap,
  type Channel,
} from '../../channel/index.ts'
import type { ChannelSetup } from '../../channel/setup/index.ts'
import type { RuntimeTimeout } from '../../runtime/types/index.ts'

/**
 * Exponential backoff settings, all optional
 */
export type ReconnectOptions = {
  /**
   * Wait before the first retry in ms, 100 by default
   */
  readonly initialDelay?: number

  /**
   * Cap on the wait in ms, 30 seconds by default
   */
  readonly maxDelay?: number

  /**
   * Multiplier per attempt, 2 doubles the wait each time
   */
  readonly factor?: number

  /**
   * Random spread either side of the delay, 0 to 1, 0.2 by default
   */
  readonly jitter?: number

  /**
   * Give up after this many failures in a row, never by default
   */
  readonly maxAttempts?: number
}

/**
 * Optional hooks for watching the connection come and go
 */
export type ReconnectEvents = {
  /**
   * Every successful connect, including after a reconnect
   * @param channel the new live channel
   */
  onConnect?(channel: Channel): void

  /**
   * The channel closed, a retry is about to be scheduled
   * @param channel the one that just went
   */
  onDisconnect?(channel: Channel): void

  /**
   * Fires just before the wait, good for logging
   * @param attempt counts from 1 and resets after a good connect
   * @param delay wait in ms
   * @param error why the last try failed
   */
  onRetry?(attempt: number, delay: number, error: unknown): void
}

/**
 * ReconnectOptions after the defaults are applied
 */
type Backoff = {
  /**
   * First retry wait, in ms
   */
  readonly initialDelay: number

  /**
   * Longest wait, in ms
   */
  readonly maxDelay: number

  /**
   * Growth per attempt
   */
  readonly factor: number

  /**
   * Random spread, 0 to 1
   */
  readonly jitter: number

  /**
   * Infinity to keep trying for ever
   */
  readonly maxAttempts: number
}

/**
 * Keeps a client connection alive, reconnecting with backoff after drops
 * @class
 */
export class ReconnectingClient {
  /**
   * How long a connection has to last before earlier failures are forgotten
   */
  private static readonly settledAfter: number = 1000

  /**
   * Where each of its channels points back to it
   */
  private static readonly key: AttributeKey<ReconnectingClient> =
    new AttributeKey<ReconnectingClient>('netify:reconnect')

  /**
   * State that outlives each connection
   */
  public readonly attributes: AttributeMap

  /**
   * Set up with handlers already, used for connect
   */
  private readonly bootstrap: Bootstrap

  /**
   * Marks each new channel as one of its own
   */
  private readonly tag: ChannelSetup

  /**
   * Where it reconnects to
   */
  private address: ConnectOptions

  /**
   * Retry timing with defaults filled in
   */
  private readonly backoff: Backoff

  /**
   * User hooks, any of them may be missing
   */
  private readonly events: ReconnectEvents

  /**
   * waitForChannel callers still owed a channel
   */
  private readonly waiters: PromiseWithResolvers<Channel>[]

  /**
   * Live channel, or null between connections
   */
  private current: Channel | null

  /**
   * Pending retry so stop can cancel it
   */
  private timer: RuntimeTimeout | null

  /**
   * Failures since the last good connect
   */
  private attempts: number

  /**
   * Whether it's between start and stop or giving up
   */
  private running: boolean

  /**
   * Bumped on every stop
   */
  private run: number

  /**
   * Checks the backoff settings, connecting waits for start
   * @param bootstrap a configured client bootstrap
   * @param address where to connect
   * @param options backoff timing
   * @param events optional connect, disconnect and retry hooks
   */
  public constructor(
    bootstrap: Bootstrap,
    address: ConnectOptions,
    options: ReconnectOptions = {},
    events: ReconnectEvents = {},
  ) {
    const reason = ReconnectingClient.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.bootstrap = bootstrap
    this.address = address
    this.attributes = new AttributeMap()
    this.tag = (channel: Channel): void => {
      channel.attributes.set<ReconnectingClient>(ReconnectingClient.key, this)
    }
    this.events = events
    this.backoff = {
      initialDelay: options.initialDelay ?? 100,
      maxDelay: options.maxDelay ?? 30_000,
      factor: options.factor ?? 2,
      jitter: options.jitter ?? 0.2,
      maxAttempts: options.maxAttempts ?? Number.POSITIVE_INFINITY,
    }
    this.waiters = []
    this.current = null
    this.timer = null
    this.attempts = 0
    this.running = false
    this.run = 0
  }

  /**
   * Error text for the first bad setting, or null
   * @param options what the caller passed in
   */
  private static refusal(options: ReconnectOptions): string | null {
    if ((options.initialDelay ?? 1) <= 0) return 'Delay is invalid'
    if ((options.maxDelay ?? 1) <= 0) return 'Delay is invalid'
    if ((options.factor ?? 1) < 1) return 'Factor is invalid'
    if ((options.jitter ?? 0) < 0 || (options.jitter ?? 0) > 1) {
      return 'Jitter is invalid'
    }

    if ((options.maxAttempts ?? 1) < 1) return 'Attempts are invalid'

    return null
  }

  /**
   * The client that opened a channel, or null
   * @param channel any connection
   */
  public static of(channel: Channel): ReconnectingClient | null {
    return channel.attributes.get<ReconnectingClient>(ReconnectingClient.key)
  }

  /**
   * Where it connects to now
   */
  public get target(): ConnectOptions {
    return this.address
  }

  /**
   * Null while disconnected, so grab a fresh one rather than holding on to it
   */
  public get channel(): Channel | null {
    return this.current
  }

  /**
   * Whether it's started, not stopped and still trying
   */
  public get isRunning(): boolean {
    return this.running
  }

  /**
   * Resolves with the first channel, calling it again is harmless
   */
  public start(): Promise<Channel> {
    if (!this.running) {
      this.running = true
      this.attempts = 0
      void this.attempt()
    }

    return this.waitForChannel()
  }

  /**
   * Resolves straight away if connected, rejects if stopped
   */
  public waitForChannel(): Promise<Channel> {
    if (this.current !== null) return Promise.resolve(this.current)
    if (!this.running) return Promise.reject(new Error('Client is stopped'))

    const waiter = Promise.withResolvers<Channel>()
    this.waiters.push(waiter)
    return waiter.promise
  }

  /**
   * Cancels any retry, rejects waiters and waits for the channel to close
   */
  public async stop(): Promise<void> {
    this.running = false
    this.run += 1
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    this.reject(new Error('Client is stopped'))

    const channel = this.current
    this.current = null
    if (channel !== null) {
      await channel.close()
      await channel.closed
    }
  }

  /**
   * Hangs up and connects somewhere else straight away
   * @param address the new target
   */
  public redirect(address: ConnectOptions): void {
    if (!this.running) throw new Error('Client is stopped')

    this.address = address
    this.attempts = 0
    this.run += 1
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null

    const channel = this.current
    this.current = null
    if (channel !== null) {
      this.events.onDisconnect?.(channel)
      void channel.close()
    }

    void this.attempt()
  }

  /**
   * One connect try, closing the result if stop came in meanwhile
   */
  private async attempt(): Promise<void> {
    this.timer = null
    if (!this.running) return

    const run = this.run
    let channel: Channel
    try {
      channel = await this.bootstrap.connect(this.address, this.tag)
    } catch (error) {
      if (run === this.run) this.retry(error)
      return
    }

    if (this.isStale(run)) {
      await channel.close()
      return
    }

    this.connected(channel)
  }

  /**
   * Read fresh after an await, since stop may have run in between
   * @param run which run started it
   */
  private isStale(run: number): boolean {
    return !this.running || run !== this.run
  }

  /**
   * Wakes waiters and arranges a retry for the next drop
   * @param channel freshly connected
   */
  private connected(channel: Channel): void {
    const since = performance.now()

    this.current = channel
    this.events.onConnect?.(channel)
    for (const waiter of this.waiters.splice(0)) waiter.resolve(channel)

    void channel.closed.then((): void => {
      if (this.current !== channel) return
      this.current = null
      if (performance.now() - since >= ReconnectingClient.settledAfter) {
        this.attempts = 0
      }

      this.events.onDisconnect?.(channel)
      this.retry(new Error('Connection was closed'))
    })
  }

  /**
   * Sets a timer for the next try, or rejects waiters once maxAttempts is used up
   * @param error why the last try failed
   */
  private retry(error: unknown): void {
    if (!this.running) return

    this.attempts += 1
    if (this.attempts > this.backoff.maxAttempts) {
      this.running = false
      this.reject(new Error('Reconnect gave up', { cause: error }))
      return
    }

    const delay = this.delayFor(this.attempts)
    this.events.onRetry?.(this.attempts, delay, error)
    this.timer = setTimeout((): void => {
      void this.attempt()
    }, delay)
  }

  /**
   * Exponential delay capped at maxDelay, then jittered either way
   * @param attempt counts from 1
   */
  private delayFor(attempt: number): number {
    const base = Math.min(
      this.backoff.maxDelay,
      this.backoff.initialDelay * this.backoff.factor ** (attempt - 1),
    )

    const spread = base * this.backoff.jitter
    return Math.max(0, Math.round(base - spread + Math.random() * spread * 2))
  }

  /**
   * Empties the waiter list, failing each one
   * @param error what they all get rejected with
   */
  private reject(error: Error): void {
    for (const waiter of this.waiters.splice(0)) waiter.reject(error)
  }
}
