import { Cluster } from '../../../cluster/index.ts'
import { RestartPolicy } from '../../../cluster/restart/index.ts'
import { type Logger, ConsoleLogger } from '../../../logger/index.ts'
import { News } from '../../../news/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type { RuntimeThread } from '../../../runtime/types/index.ts'
import { WorkerScript } from '../../script/index.ts'
import { WorkerProtocol } from '../protocol/index.ts'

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
   * Extra arguments passed into each thread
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
 * Runs server threads in one process, like Cluster but sharing memory
 * @class
 */
export class WorkerGroup {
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
  private readonly threads: (RuntimeThread | null)[]

  /**
   * Start timestamp for the thread in each slot
   */
  private readonly births: number[]

  /**
   * Backoff for threads that keep dying
   */
  private readonly policy: RestartPolicy

  /**
   * Threads with a stop callback
   */
  private readonly stoppable: Set<RuntimeThread>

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
    this.name = crypto.randomUUID()
    this.secret = crypto.randomUUID() + crypto.randomUUID()
    this.logger = options.logger ?? new ConsoleLogger()
    this.threads = Array.from({ length: this.count }, (): null => null)
    this.births = Array.from({ length: this.count }, (): number => 0)
    this.policy = new RestartPolicy(this.count, false)
    this.stoppable = new Set<RuntimeThread>()
    this.running = false
    this.restarts = 0
    News.shared.group(this)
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
    return WorkerProtocol.shared.awaitShared()
  }

  /**
   * Runs a callback before this thread stops
   * @param callback cleanup to run
   */
  public static onStop(callback: () => void | Promise<void>): void {
    WorkerProtocol.shared.onStop(callback)
  }

  /**
   * Number of threads
   */
  public get size(): number {
    return this.count
  }

  /**
   * True between start and stop
   */
  public get isRunning(): boolean {
    return this.running
  }

  /**
   * Counts since the group started
   */
  public get stats(): WorkerGroupStats {
    const alive = this.threads.filter(
      (thread: RuntimeThread | null): boolean => thread !== null,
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

    this.policy.cancel()

    const threads = this.threads.filter(
      (thread: RuntimeThread | null): thread is RuntimeThread =>
        thread !== null,
    )
    this.threads.fill(null)
    await Promise.all(
      threads.map((thread: RuntimeThread): Promise<void> =>
        this.retire(thread),
      ),
    )
  }

  /**
   * Starts one thread with its id and the shared memory
   * @param index the thread's id
   */
  private spawn(index: number): RuntimeThread {
    const inherited: Record<string, string> = {}
    for (const [key, value] of Object.entries(process.env)) {
      if (value !== undefined) inherited[key] = value
    }

    const thread = Runtime.current.spawnThread({
      /**
       * Entry file to run
       */
      script: WorkerScript.shared.resolve(this.options.script),
      /**
       * Parent env plus thread id, group size, name and secret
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
       * Extra arguments for the thread
       */
      argv: [...(this.options.argv ?? [])],
    })
    thread.onMessage((data: unknown): void => {
      if (data === WorkerProtocol.stoppableMessage) {
        this.stoppable.add(thread)
      }
    })
    thread.onError((err: unknown): void => {
      this.died(index, thread, err)
    })
    thread.onClose((): void => {
      this.died(index, thread, null)
    })

    if (this.options.shared !== undefined) {
      thread.postMessage(
        WorkerProtocol.shared.createShared(this.options.shared),
      )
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
  private died(index: number, thread: RuntimeThread, err: unknown): void {
    this.stoppable.delete(thread)
    if (this.threads[index] !== thread) return
    this.threads[index] = null
    void thread.terminate()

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
    this.restarts += 1
    this.policy.restart(index, lived >= RestartPolicy.stableAfter, (): void => {
      if (this.running && this.threads[index] === null) {
        this.threads[index] = this.spawn(index)
      }
    })
  }

  /**
   * Asks a thread to stop
   * @param thread one to stop
   */
  private async retire(thread: RuntimeThread): Promise<void> {
    if (!this.stoppable.has(thread)) {
      await thread.terminate()
      return
    }

    const gone = Promise.withResolvers<undefined>()
    thread.onClose((): void => {
      gone.resolve(undefined)
    })
    const timer = setTimeout((): void => {
      void thread.terminate()
      gone.resolve(undefined)
    }, this.options.stopTimeout ?? 10000)
    timer.unref()

    try {
      try {
        thread.postMessage(WorkerProtocol.stopMessage)
      } catch {
        try {
          await thread.terminate()
        } catch {
          return
        }

        return
      }

      await gone.promise
    } finally {
      clearTimeout(timer)
      this.stoppable.delete(thread)
    }
  }
}
