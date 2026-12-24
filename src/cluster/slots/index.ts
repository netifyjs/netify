import { Runtime } from '../../runtime/index.ts'
import type { RuntimeProcess } from '../../runtime/types/index.ts'
import type { ClusterOptions } from '../manager/index.ts'
import { RestartPolicy } from '../restart/index.ts'

/**
 * One slot of a cluster
 */
export type ClusterWorker = {
  /**
   * Its place in the cluster
   */
  readonly index: number

  /**
   * Process in it, or null
   */
  readonly pid: number | null

  /**
   * Whether it said it's ready
   */
  readonly isReady: boolean

  /**
   * Milliseconds since it started
   */
  readonly age: number
}

/**
 * Manages live worker slots, readiness, retirement and rolling replacement
 * @class
 */
export class WorkerSlots {
  /**
   * What a listening worker sends
   */
  public static readonly readyMessage: string = 'netify:ready'

  /**
   * Uptime after ready that counts as started
   */
  private static readonly settledAfter: number = 250

  /**
   * Milliseconds between looks at a slot waiting for a replacement
   */
  private static readonly checkEvery: number = 25

  /**
   * Kept for spawning workers
   */
  private readonly options: ClusterOptions

  /**
   * Resolved worker count
   */
  private readonly count: number

  /**
   * Milliseconds a worker gets to be ready
   */
  private readonly readyTimeout: number

  /**
   * Builds the environment for a worker slot
   */
  private readonly environment: (
    index: number,
  ) => Readonly<Record<string, string | undefined>>

  /**
   * Reports whether the owning cluster is still running
   */
  private readonly isRunning: () => boolean

  /**
   * Notifies the owning cluster after an active slot exits
   */
  private readonly onExit: (index: number, started: boolean) => void

  /**
   * One slot per worker index, null while nothing is running there
   */
  private readonly processes: (RuntimeProcess | null)[]

  /**
   * Readiness of every live worker
   */
  private readonly readiness: Map<RuntimeProcess, PromiseWithResolvers<boolean>>

  /**
   * Start timestamp per live worker
   */
  private readonly births: Map<RuntimeProcess, number>

  /**
   * Ready timestamp per live worker
   */
  private readonly readied: Map<RuntimeProcess, number>

  /**
   * @param options script, arguments and timeouts
   * @param count number of worker slots
   * @param environment builds the environment for each slot
   * @param isRunning checks whether the cluster is still active
   * @param onExit handles an active slot exiting unexpectedly
   */
  public constructor(
    options: ClusterOptions,
    count: number,
    environment: (
      index: number,
    ) => Readonly<Record<string, string | undefined>>,
    isRunning: () => boolean,
    onExit: (index: number, started: boolean) => void,
  ) {
    this.options = options
    this.count = count
    this.readyTimeout = options.readyTimeout ?? 10000
    this.environment = environment
    this.isRunning = isRunning
    this.onExit = onExit
    this.processes = Array.from({ length: count }, (): null => null)
    this.readiness = new Map<RuntimeProcess, PromiseWithResolvers<boolean>>()
    this.births = new Map<RuntimeProcess, number>()
    this.readied = new Map<RuntimeProcess, number>()
  }

  /**
   * Worker processes running right now
   */
  public get alive(): number {
    return this.readiness.size
  }

  /**
   * The worker in each slot
   */
  public get workers(): readonly ClusterWorker[] {
    const now = performance.now()

    return this.processes.map(
      (child: RuntimeProcess | null, index: number): ClusterWorker => ({
        index,
        pid: child?.pid ?? null,
        isReady: child !== null && this.readied.has(child),
        age: child === null ? 0 : now - (this.births.get(child) ?? now),
      }),
    )
  }

  /**
   * Spawns a worker in every slot
   */
  public startAll(): void {
    for (let index = 0; index < this.count; index++) {
      this.processes[index] = this.spawn(index)
    }
  }

  /**
   * Spawns a replacement if the slot is still empty
   * @param index slot to refill
   */
  public respawnIfEmpty(index: number): void {
    if (this.processes[index] === null) {
      this.processes[index] = this.spawn(index)
    }
  }

  /**
   * Waits for every slot to have a ready worker, false if one never does
   */
  public async whenReady(): Promise<boolean> {
    const slots = await Promise.all<boolean>(
      this.processes.map((_: RuntimeProcess | null, index: number) =>
        this.fill(index),
      ),
    )

    return slots.every((ready: boolean): boolean => ready)
  }

  /**
   * Stops every live worker and clears all slots
   */
  public async stopAll(): Promise<void> {
    const children = [...this.readiness.keys()]
    this.processes.fill(null)
    await Promise.all(
      children.map((child: RuntimeProcess): Promise<void> =>
        this.retire(child),
      ),
    )
  }

  /**
   * Stops the current worker in a slot before starting its replacement
   * @param index slot to replace
   */
  public async replaceAfter(index: number): Promise<boolean> {
    const old = this.processes[index] ?? null
    this.processes[index] = null
    if (old !== null) await this.retire(old)
    if (!this.isRunning()) return false

    const fresh = this.spawn(index)
    this.processes[index] = fresh
    return this.waitReady(fresh)
  }

  /**
   * Starts a replacement worker before retiring the current one
   * @param index slot to replace
   */
  public async replaceBefore(index: number): Promise<boolean> {
    const fresh = this.spawn(index)
    if (
      !(await this.waitReady(fresh)) ||
      !this.isRunning() ||
      fresh.exitCode !== null ||
      fresh.killed
    ) {
      await this.retire(fresh)
      return false
    }

    const old = this.processes[index] ?? null
    this.processes[index] = fresh
    if (old !== null) await this.retire(old)
    return true
  }

  /**
   * Waits for a slot's worker, or one that replaces it, to be ready
   * @param index the slot
   */
  private async fill(index: number): Promise<boolean> {
    const deadline = performance.now() + this.readyTimeout
    while (this.isRunning() && performance.now() < deadline) {
      const child = this.processes[index] ?? null
      if (child !== null) {
        const left = deadline - performance.now()
        if (await this.waitReady(child, left)) return true
      } else if (this.options.restart === false) return false

      await Runtime.current.sleep(WorkerSlots.checkEvery)
    }

    return false
  }

  /**
   * Launches one worker with its slot environment
   * @param index slot to fill
   */
  private spawn(index: number): RuntimeProcess {
    const child: RuntimeProcess = Runtime.current.spawnProcess({
      /**
       * Entry file to run
       */
      script: this.options.script,
      /**
       * Extra command-line arguments
       */
      argv: this.options.argv,
      /**
       * Worker environment variables
       */
      env: this.environment(index),
      /**
       * Notes a ready worker
       * @param message incoming IPC message
       */
      onMessage: (message: unknown): void => {
        if (message === WorkerSlots.readyMessage) {
          this.readiness.get(child)?.resolve(true)
          this.readied.set(child, performance.now())
        }
      },
      /**
       * Cleans up slot state and notifies the cluster
       */
      onExit: (): void => {
        this.readiness.get(child)?.resolve(false)
        this.readiness.delete(child)
        const started = this.started(child)
        this.births.delete(child)
        this.readied.delete(child)
        if (this.processes[index] !== child) return

        this.processes[index] = null
        this.onExit(index, started)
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
  private started(child: RuntimeProcess): boolean {
    const now = performance.now()
    const readied = this.readied.get(child)
    if (readied !== undefined) return now - readied >= WorkerSlots.settledAfter

    const born = this.births.get(child)
    return born === undefined || now - born >= RestartPolicy.stableAfter
  }

  /**
   * Waits for ready, false if it never comes
   * @param child the worker
   * @param timeout milliseconds it gets
   */
  private async waitReady(
    child: RuntimeProcess,
    timeout: number = this.readyTimeout,
  ): Promise<boolean> {
    const readiness = this.readiness.get(child)
    if (readiness === undefined) return false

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
  private async retire(child: RuntimeProcess): Promise<void> {
    if (child.exitCode !== null || child.killed) {
      await child.exited
      return
    }

    const timer = setTimeout((): void => {
      this.signal(child, 'SIGKILL')
    }, this.options.stopTimeout ?? 10000)
    timer.unref()

    try {
      this.signal(child, 'SIGTERM')
      await child.exited
    } finally {
      clearTimeout(timer)
    }
  }

  /**
   * Sends a signal to a worker
   * @param child the worker
   * @param name signal to send
   */
  private signal(child: RuntimeProcess, name: NodeJS.Signals): void {
    try {
      child.kill(name)
    } catch {
      return
    }
  }
}
