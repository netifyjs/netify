import { Cluster } from '../../cluster/index.ts'
import { type Logger, ConsoleLogger } from '../../logger/index.ts'

/**
 * Settings for a group of server threads
 */
export type WorkerGroupOptions = {
  /**
   * Script each thread runs, usually a server binding with reusePort
   */
  readonly script: string | URL

  /**
   * How many threads, one per core by default
   */
  readonly workers?: number

  /**
   * Memory every thread can see, handed over as each one starts
   */
  readonly shared?: SharedArrayBuffer

  /**
   * Extra environment variables for each thread
   */
  readonly env?: Readonly<Record<string, string>>

  /**
   * Extra arguments, they show up at the end of Bun.argv in each thread
   */
  readonly argv?: readonly string[]

  /**
   * Restarts dead threads
   */
  readonly restart?: boolean

  /**
   * Milliseconds a stopping thread gets
   */
  readonly stopTimeout?: number

  /**
   * Told about dead threads
   */
  readonly logger?: Logger
}

/**
 * Counts since the group started
 */
export type WorkerGroupStats = {
  /**
   * Threads running right now
   */
  readonly alive: number

  /**
   * Threads restarted after a crash
   */
  readonly restarts: number
}

/**
 * The message a thread gets with the shared memory
 */
type SharedMessage = {
  /**
   * Tags the message
   */
  readonly kind: 'netify:shared'

  /**
   * The shared memory
   */
  readonly buffer: SharedArrayBuffer
}

/**
 * Runs server threads in one process, like Cluster but sharing memory
 * @class
 */
export class WorkerGroup {
  /**
   * Tells a thread to stop
   */
  private static readonly stopMessage: string = 'netify:stop'

  /**
   * Sent by a thread with a stop callback
   */
  private static readonly stoppableMessage: string = 'netify:stoppable'

  /**
   * A thread that lives this long counts as started
   */
  private static readonly stableAfter: number = 10_000

  /**
   * Wait before the second quick restart
   */
  private static readonly firstBackoff: number = 250

  /**
   * Longest wait between restarts
   */
  private static readonly maxBackoff: number = 10_000

  /**
   * Script, size and shared memory
   */
  private readonly options: WorkerGroupOptions

  /**
   * Number of threads
   */
  private readonly count: number

  /**
   * Random name the threads' shard links share
   */
  private readonly name: string

  /**
   * Random secret for the shard links
   */
  private readonly secret: string

  /**
   * Hears about dead threads
   */
  private readonly logger: Logger

  /**
   * Thread in each slot, or null
   */
  private readonly threads: (Worker | null)[]

  /**
   * When the thread in each slot started
   */
  private readonly births: number[]

  /**
   * Quick deaths in a row, per slot
   */
  private readonly crashes: number[]

  /**
   * Pending restart timers, per slot
   */
  private readonly pending: (Timer | null)[]

  /**
   * Threads with a stop callback
   */
  private readonly stoppable: Set<Worker>

  /**
   * True between start and stop
   */
  private running: boolean

  /**
   * Threads restarted after a crash
   */
  private restarts: number

  /**
   * Sets up an idle group
   * @param options script, size and shared memory
   */
  public constructor(options: WorkerGroupOptions) {
    const reason = WorkerGroup.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.options = options
    this.count = options.workers ?? navigator.hardwareConcurrency
    this.name = crypto.randomUUID().slice(0, 8)
    this.secret = crypto.randomUUID() + crypto.randomUUID()
    this.logger = options.logger ?? new ConsoleLogger()
    this.threads = Array.from({ length: this.count }, (): null => null)
    this.births = Array.from({ length: this.count }, (): number => 0)
    this.crashes = Array.from({ length: this.count }, (): number => 0)
    this.pending = Array.from({ length: this.count }, (): null => null)
    this.stoppable = new Set<Worker>()
    this.running = false
    this.restarts = 0
  }

  /**
   * Why the options are bad, or null
   * @param options group settings
   */
  private static refusal(options: WorkerGroupOptions): string | null {
    const count = options.workers ?? navigator.hardwareConcurrency
    if (!Number.isInteger(count) || count < 1) return 'Worker count is invalid'

    const timeout = options.stopTimeout
    if (timeout !== undefined && (!Number.isFinite(timeout) || timeout < 0)) {
      return 'Timeout is invalid'
    }

    return null
  }

  /**
   * Waits for the shared memory, call it from inside a thread
   */
  public static shared(): Promise<SharedArrayBuffer> {
    const { promise, resolve } = Promise.withResolvers<SharedArrayBuffer>()

    const listener = (event: MessageEvent<unknown>): void => {
      if (!WorkerGroup.isShared(event.data)) return
      removeEventListener('message', listener)
      resolve(event.data.buffer)
    }
    addEventListener('message', listener)
    return promise
  }

  /**
   * Runs a callback before this thread stops
   * @param callback cleanup to run
   */
  public static onStop(callback: () => void | Promise<void>): void {
    const listener = (event: MessageEvent<unknown>): void => {
      if (event.data !== WorkerGroup.stopMessage) return
      removeEventListener('message', listener)
      void Promise.resolve()
        .then(callback)
        .then(
          (): void => {
            process.exit(0)
          },
          (err: unknown): void => {
            new ConsoleLogger().warn({ err }, 'Stop callback failed')
            process.exit(1)
          },
        )
    }
    addEventListener('message', listener)
    postMessage(WorkerGroup.stoppableMessage)
  }

  /**
   * Spots the shared memory message
   * @param data whatever the thread was sent
   */
  private static isShared(data: unknown): data is SharedMessage {
    return (
      typeof data === 'object' &&
      data !== null &&
      'kind' in data &&
      data.kind === 'netify:shared'
    )
  }

  /**
   * Number of threads
   */
  public get size(): number {
    return this.count
  }

  /**
   * Counts since the group started
   */
  public get stats(): WorkerGroupStats {
    const alive = this.threads.filter(
      (thread: Worker | null): boolean => thread !== null,
    ).length

    return { alive, restarts: this.restarts }
  }

  /**
   * Starts every thread
   */
  public start(): this {
    if (this.running) return this
    this.running = true

    for (let index = 0; index < this.count; index++) {
      this.threads[index] = this.spawn(index)
    }

    return this
  }

  /**
   * Stops every thread
   */
  public async stop(): Promise<void> {
    this.running = false

    for (const timer of this.pending) {
      if (timer !== null) clearTimeout(timer)
    }

    this.pending.fill(null)

    const threads = this.threads.filter(
      (thread: Worker | null): thread is Worker => thread !== null,
    )
    this.threads.fill(null)
    await Promise.all(
      threads.map((thread: Worker): Promise<void> => this.retire(thread)),
    )
  }

  /**
   * Starts one thread with its id and the shared memory
   * @param index the thread's id
   */
  private spawn(index: number): Worker {
    const inherited: Record<string, string> = {}
    for (const [key, value] of Object.entries(Bun.env)) {
      if (value !== undefined) inherited[key] = value
    }

    const thread = new Worker(this.options.script, {
      /**
       * Our env plus the thread's id, the group size and its name
       */
      env: {
        ...inherited,
        ...this.options.env,
        [Cluster.workerVariable]: String(index),
        [Cluster.countVariable]: String(this.count),
        [Cluster.clusterVariable]: this.name,
        [Cluster.secretVariable]: this.secret,
      },
      /**
       * Appended to Bun.argv inside the thread
       */
      argv: [...(this.options.argv ?? [])],
    })
    thread.addEventListener('message', (event: MessageEvent<unknown>): void => {
      if (event.data === WorkerGroup.stoppableMessage) {
        this.stoppable.add(thread)
      }
    })
    thread.addEventListener('error', (event: ErrorEvent): void => {
      const err: unknown = event.error ?? new Error(event.message)
      this.died(index, thread, err)
    })
    thread.addEventListener('close', (): void => {
      this.died(index, thread, null)
    })

    if (this.options.shared !== undefined) {
      const message: SharedMessage = {
        kind: 'netify:shared',
        buffer: this.options.shared,
      }
      thread.postMessage(message)
    }

    this.births[index] = performance.now()
    return thread
  }

  /**
   * Reports a dead thread and refills its slot
   * @param index the thread's id
   * @param thread the one that died
   * @param err what killed it, or null
   */
  private died(index: number, thread: Worker, err: unknown): void {
    this.stoppable.delete(thread)
    if (this.threads[index] !== thread) return
    this.threads[index] = null
    thread.terminate()

    if (err === null) this.logger.warn({ worker: index }, 'Worker exited')
    else this.logger.warn({ err, worker: index }, 'Worker failed')

    if (!this.running || this.options.restart === false) return
    this.restart(index, performance.now() - (this.births[index] ?? 0))
  }

  /**
   * Restarts a slot's thread
   * @param index the slot
   * @param lived ms the thread ran for
   */
  private restart(index: number, lived: number): void {
    const crashes =
      lived < WorkerGroup.stableAfter ? (this.crashes[index] ?? 0) + 1 : 0
    this.crashes[index] = crashes
    this.restarts += 1

    const delay =
      crashes <= 1
        ? 0
        : Math.min(
            WorkerGroup.maxBackoff,
            WorkerGroup.firstBackoff * 2 ** (crashes - 2),
          )
    if (delay === 0) {
      this.threads[index] = this.spawn(index)
      return
    }

    const timer = setTimeout((): void => {
      this.pending[index] = null
      if (this.running && this.threads[index] === null) {
        this.threads[index] = this.spawn(index)
      }
    }, delay)
    timer.unref()
    this.pending[index] = timer
  }

  /**
   * Asks a thread to stop
   * @param thread one to stop
   */
  private async retire(thread: Worker): Promise<void> {
    if (!this.stoppable.has(thread)) {
      thread.terminate()
      return
    }

    const gone = Promise.withResolvers<undefined>()
    thread.addEventListener('close', (): void => {
      gone.resolve(undefined)
    })
    const timer = setTimeout((): void => {
      thread.terminate()
      gone.resolve(undefined)
    }, this.options.stopTimeout ?? 10000)

    thread.postMessage(WorkerGroup.stopMessage)
    await gone.promise
    clearTimeout(timer)
    this.stoppable.delete(thread)
  }
}
