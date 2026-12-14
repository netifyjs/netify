import { fileURLToPath } from 'node:url'

import { Cluster } from '../../cluster/index.ts'
import { RestartPolicy } from '../../cluster/restart/index.ts'
import { type Logger, ConsoleLogger } from '../../logger/index.ts'
import { Runtime } from '../../runtime/index.ts'
import type { RuntimeThread } from '../../runtime/types/index.ts'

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
   * When the thread in each slot started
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
    this.name = crypto.randomUUID().slice(0, 8)
    this.secret = crypto.randomUUID() + crypto.randomUUID()
    this.logger = options.logger ?? new ConsoleLogger()
    this.threads = Array.from({ length: this.count }, (): null => null)
    this.births = Array.from({ length: this.count }, (): number => 0)
    this.policy = new RestartPolicy(this.count, false)
    this.stoppable = new Set<RuntimeThread>()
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
    const channel = Runtime.current.workerChannel()
    if (channel === null) {
      return Promise.reject(new Error('Not running in a worker thread'))
    }

    const { promise, resolve } = Promise.withResolvers<SharedArrayBuffer>()
    let settled = false

    channel.onMessage((data: unknown): void => {
      if (settled || !WorkerGroup.isShared(data)) return
      settled = true
      resolve(data.buffer)
    })
    return promise
  }

  /**
   * Runs a callback before this thread stops
   * @param callback cleanup to run
   */
  public static onStop(callback: () => void | Promise<void>): void {
    const channel = Runtime.current.workerChannel()
    if (channel === null) return

    let stopped = false
    channel.onMessage((data: unknown): void => {
      if (stopped || data !== WorkerGroup.stopMessage) return
      stopped = true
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
    })
    channel.postMessage(WorkerGroup.stoppableMessage)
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
      script: WorkerGroup.scriptPath(this.options.script),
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
      if (data === WorkerGroup.stoppableMessage) {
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
   * Resolves a script path or URL to a filesystem path
   * @param script entry path or URL
   */
  private static scriptPath(script: string | URL): string {
    if (script instanceof URL) {
      return script.protocol === 'file:' ? fileURLToPath(script) : script.href
    }

    if (script.startsWith('file://')) return fileURLToPath(script)

    return script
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

    thread.postMessage(WorkerGroup.stopMessage)
    await gone.promise
    clearTimeout(timer)
    this.stoppable.delete(thread)
  }
}
