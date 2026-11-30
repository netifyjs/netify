import { ConsoleLogger } from '../logger/index.ts'

/**
 * What to run and how many copies
 */
export type ClusterOptions = {
  /**
   * Path to the entry file, run with bun
   */
  readonly script: string

  /**
   * Defaults to one per CPU core
   */
  readonly workers?: number

  /**
   * On by default, set false to let crashed workers stay dead
   */
  readonly restart?: boolean

  /**
   * Appended after the script path
   */
  readonly argv?: readonly string[]

  /**
   * Merged over the parent's environment
   */
  readonly env?: Readonly<Record<string, string>>

  /**
   * How long a stopping worker gets before it's killed in milliseconds, 10000 by default
   */
  readonly stopTimeout?: number

  /**
   * How long reload waits for a new worker to call ready in milliseconds, 10000 by default
   */
  readonly readyTimeout?: number
}

/**
 * Counts since the cluster started
 */
export type ClusterStats = {
  /**
   * Worker processes running right now
   */
  readonly alive: number

  /**
   * Workers restarted after a crash
   */
  readonly restarts: number
}

/**
 * How reload replaces each worker
 */
export type ReloadOrder = 'start-first' | 'stop-first'

/**
 * Whatever Bun.spawn hands back
 */
type Worker = ReturnType<typeof Bun.spawn>

/**
 * Forks one script across a shared port
 * @class
 */
export class Cluster {
  /**
   * Env var a worker reads to find its own index
   */
  public static readonly workerVariable: string = 'NETIFY_WORKER'

  /**
   * Env var a worker reads to find the cluster size
   */
  public static readonly countVariable: string = 'NETIFY_WORKERS'

  /**
   * Env var a worker reads to find which cluster it's in
   */
  public static readonly clusterVariable: string = 'NETIFY_CLUSTER'

  /**
   * Env var holding the link secret
   */
  public static readonly secretVariable: string = 'NETIFY_SECRET'

  /**
   * What a listening worker sends
   */
  private static readonly readyMessage: string = 'netify:ready'

  /**
   * A worker that lives this long counts as started
   */
  private static readonly stableAfter: number = 10_000

  /**
   * Uptime after ready that counts as started
   */
  private static readonly settledAfter: number = 250

  /**
   * Wait before the second quick restart
   */
  private static readonly firstBackoff: number = 250

  /**
   * Longest wait between restarts
   */
  private static readonly maxBackoff: number = 10_000

  /**
   * Kept for respawning workers later
   */
  private readonly options: ClusterOptions

  /**
   * Resolved worker count, fixed for the cluster's lifetime
   */
  private readonly count: number

  /**
   * Random name shared by every worker in this cluster
   */
  private readonly name: string

  /**
   * Random secret for the shard links
   */
  private readonly secret: string

  /**
   * One slot per worker index, null while nothing is running there
   */
  private readonly processes: (Worker | null)[]

  /**
   * Readiness of every live worker
   */
  private readonly readiness: Map<Worker, PromiseWithResolvers<boolean>>

  /**
   * When each worker started
   */
  private readonly births: Map<Worker, number>

  /**
   * When each worker called ready
   */
  private readonly readied: Map<Worker, number>

  /**
   * Quick crashes in a row, per slot
   */
  private readonly crashes: number[]

  /**
   * Restarts waiting out their backoff, per slot
   */
  private readonly pending: (Timer | null)[]

  /**
   * Cleared by stop
   */
  private running: boolean

  /**
   * Reload in progress
   */
  private reloading: boolean

  /**
   * Workers restarted after a crash
   */
  private restarts: number

  /**
   * Doesn't spawn anything yet, call start for that
   * @param options script, worker count and restart policy
   */
  public constructor(options: ClusterOptions) {
    const reason = Cluster.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    this.options = options
    this.count = options.workers ?? navigator.hardwareConcurrency
    this.name = crypto.randomUUID().slice(0, 8)
    this.secret = crypto.randomUUID() + crypto.randomUUID()
    this.processes = Array.from({ length: this.count }, (): null => null)
    this.readiness = new Map<Worker, PromiseWithResolvers<boolean>>()
    this.births = new Map<Worker, number>()
    this.readied = new Map<Worker, number>()
    this.crashes = Array.from({ length: this.count }, (): number => 0)
    this.pending = Array.from({ length: this.count }, (): null => null)
    this.running = false
    this.reloading = false
    this.restarts = 0
  }

  /**
   * Checks the worker count and timeouts
   * @param options what the caller passed in
   */
  private static refusal(options: ClusterOptions): string | null {
    const count = options.workers ?? navigator.hardwareConcurrency
    if (!Number.isInteger(count) || count < 1) return 'Worker count is invalid'

    for (const timeout of [options.stopTimeout, options.readyTimeout]) {
      if (timeout !== undefined && (!Number.isFinite(timeout) || timeout < 0)) {
        return 'Timeout is invalid'
      }
    }

    return null
  }

  /**
   * Call from inside a worker to find out which one you are, null if not in a cluster
   */
  public static get workerId(): number | null {
    const value = Bun.env[Cluster.workerVariable]

    return value === undefined ? null : Number(value)
  }

  /**
   * How many siblings this worker has, null if not in a cluster
   */
  public static get workerCount(): number | null {
    const value = Bun.env[Cluster.countVariable]

    return value === undefined ? null : Number(value)
  }

  /**
   * Name of the cluster this worker is in, null if not in a cluster
   */
  public static get clusterId(): string | null {
    return Bun.env[Cluster.clusterVariable] ?? null
  }

  /**
   * Link secret from the cluster, or null
   */
  public static get secret(): string | null {
    return Bun.env[Cluster.secretVariable] ?? null
  }

  /**
   * Tells the parent this worker is listening and exits if the parent goes, call it after bind
   */
  public static ready(): void {
    if (process.send === undefined) return

    process.send(Cluster.readyMessage)
    process.once('disconnect', (): void => {
      process.exit(0)
    })
  }

  /**
   * Runs a callback on stop, then exits
   * @param callback usually a graceful shutdown
   */
  public static onStop(callback: () => void | Promise<void>): void {
    process.once('SIGTERM', (): void => {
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
  }

  /**
   * Configured worker count, not how many are alive right now
   */
  public get size(): number {
    return this.count
  }

  /**
   * Counts since the cluster started
   */
  public get stats(): ClusterStats {
    return { alive: this.readiness.size, restarts: this.restarts }
  }

  /**
   * True between start and stop
   */
  public get isRunning(): boolean {
    return this.running
  }

  /**
   * Spawns every worker, does nothing if already started
   */
  public start(): this {
    if (this.running) return this
    this.running = true

    for (let index = 0; index < this.count; index++) {
      this.processes[index] = this.spawn(index)
    }

    return this
  }

  /**
   * Waits for every worker to call ready
   */
  public async whenReady(): Promise<void> {
    await Promise.all(
      this.processes
        .filter((child: Worker | null): child is Worker => child !== null)
        .map((child: Worker): Promise<boolean> => this.waitReady(child)),
    )
  }

  /**
   * Stops every worker, killing any still running after the stop timeout
   */
  public async stop(): Promise<void> {
    this.running = false

    for (const timer of this.pending) {
      if (timer !== null) clearTimeout(timer)
    }

    this.pending.fill(null)

    const children = [...this.readiness.keys()]
    this.processes.fill(null)
    await Promise.all(
      children.map((child: Worker): Promise<void> => this.retire(child)),
    )
  }

  /**
   * Replaces workers one at a time
   * @param order start-first or stop-first
   */
  public async reload(order: ReloadOrder = 'start-first'): Promise<void> {
    if (!this.running) throw new Error('Cluster is not running')
    if (this.reloading) throw new Error('Cluster is reloading')
    this.reloading = true

    try {
      for (let index = 0; index < this.count; index++) {
        const ready =
          order === 'stop-first'
            ? await this.replaceAfter(index)
            : await this.replaceBefore(index)
        if (!this.isRunning) throw new Error('Cluster is not running')
        if (!ready) throw new Error('Worker is not ready')
      }
    } finally {
      this.reloading = false
    }
  }

  /**
   * Swaps one slot's worker, false if the new one isn't ready
   * @param index the slot
   */
  private async replaceAfter(index: number): Promise<boolean> {
    const old = this.processes[index] ?? null
    this.processes[index] = null
    if (old !== null) await this.retire(old)
    if (!this.running) return false

    const fresh = this.spawn(index)
    this.processes[index] = fresh
    return this.waitReady(fresh)
  }

  /**
   * Brings the new worker up first, false if it fails
   * @param index the slot
   */
  private async replaceBefore(index: number): Promise<boolean> {
    const fresh = this.spawn(index)
    if (!(await this.waitReady(fresh)) || !this.running) {
      await this.retire(fresh)
      return false
    }

    const old = this.processes[index] ?? null
    this.processes[index] = fresh
    if (old !== null) await this.retire(old)
    return true
  }

  /**
   * Launches one worker with its index in the environment
   * @param index which slot it fills, passed through as NETIFY_WORKER
   */
  private spawn(index: number): Worker {
    const child: Worker = Bun.spawn({
      /**
       * Runs the worker script with Bun, plus any extra args
       */
      cmd: ['bun', this.options.script, ...(this.options.argv ?? [])],
      /**
       * Our env plus the worker's index, the cluster size and its name
       */
      env: {
        ...Bun.env,
        ...this.options.env,
        [Cluster.workerVariable]: String(index),
        [Cluster.countVariable]: String(this.count),
        [Cluster.clusterVariable]: this.name,
        [Cluster.secretVariable]: this.secret,
      },
      /**
       * Workers get no stdin
       */
      stdin: 'ignore',
      /**
       * Worker output goes to this terminal
       */
      stdout: 'inherit',
      /**
       * Same for errors
       */
      stderr: 'inherit',
      /**
       * Notes a ready worker
       */
      ipc: (message: unknown): void => {
        if (message === Cluster.readyMessage) {
          this.readiness.get(child)?.resolve(true)
          this.readied.set(child, performance.now())
        }
      },
      /**
       * Brings it back unless we're stopping or restarts are off
       */
      onExit: (): void => {
        this.readiness.get(child)?.resolve(false)
        this.readiness.delete(child)
        const started = this.started(child)
        this.births.delete(child)
        this.readied.delete(child)
        if (this.processes[index] !== child) return
        this.processes[index] = null
        if (this.running && this.options.restart !== false) {
          this.restart(index, started)
        }
      },
    })

    this.readiness.set(child, Promise.withResolvers<boolean>())
    this.births.set(child, performance.now())
    return child
  }

  /**
   * Whether a worker lived long enough
   * @param child the worker
   */
  private started(child: Worker): boolean {
    const now = performance.now()
    const readied = this.readied.get(child)
    if (readied !== undefined) return now - readied >= Cluster.settledAfter

    const born = this.births.get(child)
    return born === undefined || now - born >= Cluster.stableAfter
  }

  /**
   * Restarts a crashed worker
   * @param index the slot
   * @param started whether it lived long enough
   */
  private restart(index: number, started: boolean): void {
    const crashes = started ? 0 : (this.crashes[index] ?? 0) + 1
    this.crashes[index] = crashes
    this.restarts += 1

    const delay =
      crashes <= 1
        ? 0
        : Math.min(
            Cluster.maxBackoff,
            Cluster.firstBackoff * 2 ** (crashes - 2),
          )
    if (delay === 0) {
      this.processes[index] = this.spawn(index)
      return
    }

    this.pending[index] = setTimeout((): void => {
      this.pending[index] = null
      if (this.running && this.processes[index] === null) {
        this.processes[index] = this.spawn(index)
      }
    }, delay)
  }

  /**
   * Waits for ready, false if it never comes
   * @param child the worker
   */
  private async waitReady(child: Worker): Promise<boolean> {
    const readiness = this.readiness.get(child)
    if (readiness === undefined) return false

    const timeout = this.options.readyTimeout ?? 10000
    const timer = setTimeout((): void => {
      readiness.resolve(false)
    }, timeout)
    const ready = await readiness.promise
    clearTimeout(timer)
    return ready
  }

  /**
   * Asks a worker to stop and kills it after the stop timeout
   * @param child the worker
   */
  private async retire(child: Worker): Promise<void> {
    if (child.exitCode !== null || child.killed) {
      await child.exited
      return
    }

    child.kill('SIGTERM')
    const timer = setTimeout((): void => {
      child.kill('SIGKILL')
    }, this.options.stopTimeout ?? 10000)
    await child.exited
    clearTimeout(timer)
  }
}
