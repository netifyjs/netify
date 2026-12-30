import { RestartPolicy } from '../../cluster/restart/index.ts'
import type { ProbedThread } from '../../inspection/thread/index.ts'
import { Runtime } from '../../runtime/index.ts'
import type {
  RuntimeThread,
  RuntimeTlsOptions,
  RuntimeTlsSource,
} from '../../runtime/types/index.ts'
import type { ThreadLink, ThreadLinkEvents } from '../link/index.ts'
import { ThreadPeer } from '../peer/index.ts'
import type { ThreadSetup } from '../setup/index.ts'
import { ThreadSource } from '../source/index.ts'

/**
 * What a pool runs
 */
export type ThreadPoolOptions<
  Setup extends ThreadSetup,
  Link extends ThreadLink,
> = {
  /**
   * How many threads
   */
  readonly threads: number

  /**
   * What each thread is set up with
   */
  readonly setup: Setup

  /**
   * Wires a new thread up
   */
  readonly connect: (thread: RuntimeThread, events: ThreadLinkEvents) => Link

  /**
   * Hears about anything that went wrong on a thread
   */
  readonly failed: (error: unknown) => void
}

/**
 * Connection threads sharing one port
 * @class
 */
export class ThreadPool<Setup extends ThreadSetup, Link extends ThreadLink> {
  /**
   * Thread in each slot, or null
   */
  public readonly links: (Link | null)[]

  /**
   * What to run
   */
  private readonly options: ThreadPoolOptions<Setup, Link>

  /**
   * What each thread is set up with
   */
  private setup: Setup

  /**
   * Script the threads run
   */
  private script: string

  /**
   * Backoff for threads that keep dying
   */
  private readonly policy: RestartPolicy

  /**
   * When the thread in each slot started
   */
  private readonly births: number[]

  /**
   * Times each slot was replaced
   */
  private readonly restarts: number[]

  /**
   * Whether dead threads are brought back
   */
  private running: boolean

  /**
   * Whether the threads may outlive the process
   */
  private background: boolean

  /**
   * @param options what to run
   */
  public constructor(options: ThreadPoolOptions<Setup, Link>) {
    const { threads } = options

    this.links = Array.from({ length: threads }, (): null => null)
    this.options = options
    this.setup = options.setup
    this.script = ''
    this.policy = new RestartPolicy(threads, false)
    this.births = Array.from({ length: threads }, (): number => 0)
    this.restarts = [...this.births]
    this.running = false
    this.background = false
  }

  /**
   * Starts the threads and waits for them to listen
   */
  public async start(): Promise<void> {
    const { tls } = this.setup
    if (tls !== undefined) await this.adopt(tls)

    this.script = await ThreadSource.shared.find()
    try {
      const first = await this.spawn(0).listen(this.setup)
      this.setup = { ...this.setup, port: first.port }

      await Promise.all(
        this.links
          .slice(1)
          .map((_: Link | null, index: number): Promise<unknown> =>
            this.spawn(index + 1).listen(this.setup),
          ),
      )
    } catch (error) {
      await this.stop(true)
      throw error
    }

    this.running = true
  }

  /**
   * Why a thread count can't be used, or null
   * @param threads what the options had
   */
  public static refusal(threads: number | undefined): string | null {
    if (threads === undefined) return null
    return Number.isInteger(threads) && threads > 0
      ? null
      : 'Thread count is invalid'
  }

  /**
   * Bound interface
   */
  public get hostname(): string {
    return this.setup.hostname
  }

  /**
   * Bound port
   */
  public get port(): number {
    return this.setup.port
  }

  /**
   * How each thread is doing, and asks for its next load
   * @param isCounting whether threads hold connections
   */
  public read(isCounting: boolean): readonly ProbedThread[] {
    return this.links.map((link: Link | null, slot: number): ProbedThread => {
      const waiting = link?.outbox.backlog ?? 0
      link?.measure()

      return {
        number: slot,
        isRunning: link !== null && !link.isGone,
        connections: isCounting ? (link?.size ?? 0) : null,
        load: link?.load ?? null,
        waiting,
        restarts: this.restarts[slot] ?? 0,
      }
    })
  }

  /**
   * Stops accepting and settles once the threads are gone
   * @param now whether open sockets are cut off
   */
  public async stop(now: boolean): Promise<void> {
    this.running = false
    this.policy.cancel()

    await Promise.all(
      this.active().map((link: Link): Promise<void> => link.stop(now)),
    )
  }

  /**
   * Swaps certificates on every thread, or puts the old ones back
   * @param tls replacement certificates
   */
  public async swap(tls: RuntimeTlsOptions): Promise<void> {
    const previous = this.setup

    await this.adopt(tls)
    try {
      await this.apply()
    } catch (error) {
      this.setup = previous
      await this.apply().catch(this.options.failed)
      throw error
    }
  }

  /**
   * Changes settings on every thread
   * @param changes what's different
   */
  public revise(changes: Partial<Setup>): void {
    this.setup = { ...this.setup, ...changes }
    this.apply().catch(this.options.failed)
  }

  /**
   * Lets the process exit while the threads are running
   */
  public unref(): void {
    this.background = true
    for (const link of this.links) link?.unref()
  }

  /**
   * Threads running right now
   */
  private active(): Link[] {
    return this.links.filter((link: Link | null): link is Link => link !== null)
  }

  /**
   * Uses certificates from now on, with their files read in
   * @param tls certificates and settings
   */
  private async adopt(tls: RuntimeTlsOptions): Promise<void> {
    const [key, cert, ca] = await Promise.all([
      ThreadPool.load(tls.key),
      ThreadPool.load(tls.cert),
      ThreadPool.load(tls.ca),
    ])

    this.setup = { ...this.setup, tls: { ...tls, key, cert, ca } }
  }

  /**
   * Reads a certificate or key that's a file
   * @param source what the options had
   */
  private static async load(
    source: RuntimeTlsSource | undefined,
  ): Promise<RuntimeTlsSource | undefined> {
    if (source instanceof Blob) return source.arrayBuffer()
    if (!Array.isArray(source)) return source

    return Promise.all(
      source.map(
        (
          part: string | Uint8Array | ArrayBuffer | Blob,
        ): Promise<string | Uint8Array | ArrayBuffer> =>
          part instanceof Blob ? part.arrayBuffer() : Promise.resolve(part),
      ),
    )
  }

  /**
   * Sets every running thread up again
   */
  private async apply(): Promise<void> {
    const answers = await Promise.allSettled(
      this.active().map((link: Link): Promise<unknown> =>
        link.listen(this.setup),
      ),
    )
    const refused = answers.find(
      (
        answer: PromiseSettledResult<unknown>,
      ): answer is PromiseRejectedResult => answer.status === 'rejected',
    )
    if (refused !== undefined) throw refused.reason
  }

  /**
   * Starts the thread for a slot
   * @param slot which thread
   */
  private spawn(slot: number): Link {
    const thread = Runtime.current.spawnThread({
      /**
       * Same script for every thread
       */
      script: this.script,
      /**
       * Tools watch the main thread
       */
      isBare: true,
    })
    const link = this.options.connect(thread, {
      /**
       * Its place in the pool
       */
      slot,
      /**
       * Bytes a socket sends before asking for a check
       */
      window: ThreadPeer.windowOf(this.setup.maxPendingBytes),
      /**
       * Passes a fault on
       * @param error what went wrong
       */
      failed: this.options.failed,
      /**
       * Brings the thread back
       * @param error what killed it, or null
       */
      died: (error: unknown): void => {
        this.died(slot, error)
      },
    })
    if (this.background) link.unref()

    this.links[slot] = link
    this.births[slot] = performance.now()
    return link
  }

  /**
   * Reports a dead thread and brings it back
   * @param slot which thread
   * @param error what killed it, or null
   */
  private died(slot: number, error: unknown): void {
    if (!this.running) return

    this.options.failed(new Error('Thread failed', { cause: error }))
    this.restart(slot)
  }

  /**
   * Brings a slot's thread back
   * @param slot which thread
   */
  private restart(slot: number): void {
    const lived = performance.now() - (this.births[slot] ?? 0)

    this.links[slot] = null
    this.restarts[slot] = (this.restarts[slot] ?? 0) + 1
    this.policy.restart(slot, lived >= RestartPolicy.stableAfter, (): void => {
      if (!this.running) return

      const link = this.spawn(slot)
      link.listen(this.setup).catch((error: unknown): void => {
        if (link.isGone) return

        void link.stop(true)
        this.died(slot, error)
      })
    })
  }
}
