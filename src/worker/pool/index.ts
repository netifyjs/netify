import { fileURLToPath } from 'node:url'
import type { Transferable } from 'node:worker_threads'

import { RestartPolicy } from '../../cluster/restart/index.ts'
import { Runtime } from '../../runtime/index.ts'
import type {
  RuntimeThread,
  RuntimeTimeout,
} from '../../runtime/types/index.ts'

/**
 * Settings for a pool of worker threads
 */
export type WorkerPoolOptions = {
  /**
   * Script each worker runs, it should start a WorkerService
   */
  readonly script: string | URL

  /**
   * How many threads to start, one per core by default
   */
  readonly workers?: number

  /**
   * Jobs the pool holds at once, running or waiting, extras fail straight away
   */
  readonly maxQueued?: number

  /**
   * Milliseconds a thread gets for each job it's handed before it's replaced, off by default
   */
  readonly jobTimeout?: number
}

/**
 * Counts since the pool started
 */
export type WorkerPoolStats = {
  /**
   * Jobs a thread is working on
   */
  readonly running: number

  /**
   * Jobs still waiting for a thread
   */
  readonly queued: number

  /**
   * Jobs that succeeded
   */
  readonly completed: number

  /**
   * Jobs that failed
   */
  readonly failed: number

  /**
   * Threads replaced after a crash
   */
  readonly restarts: number
}

/**
 * What the pool sends a worker
 */
export type WorkerRequest<I> = {
  /**
   * Matches the reply to the job
   */
  readonly id: number

  /**
   * The job's input
   */
  readonly input: I
}

/**
 * What a worker sends back
 */
export type WorkerReply<O> = {
  /**
   * Same id as the request
   */
  readonly id: number

  /**
   * The result
   */
  readonly output?: O

  /**
   * Error message
   */
  readonly error?: string
}

/**
 * A job that hasn't reached a thread yet
 */
type Queued<I, O> = {
  /**
   * What the thread will be sent
   */
  readonly request: WorkerRequest<I>

  /**
   * Buffers to move rather than copy
   */
  readonly transfer: readonly Transferable[]

  /**
   * Settles the caller's promise
   */
  readonly result: PromiseWithResolvers<O>
}

/**
 * A job waiting on a worker
 */
type Job<O> = {
  /**
   * Settles the caller's promise
   */
  readonly result: PromiseWithResolvers<O>

  /**
   * Which worker has it
   */
  readonly worker: number

  /**
   * Gives up on the thread, or null
   */
  readonly timer: RuntimeTimeout | null
}

/**
 * Spreads jobs over worker threads, first free thread first
 * @class
 */
export class WorkerPool<I, O> {
  /**
   * 1024 jobs held before the pool says no
   */
  public static readonly defaultMaxQueued: number = 1024

  /**
   * Jobs a thread is handed ahead of its replies
   */
  private static readonly pipelined: number = 2

  /**
   * Waiting slots used up before the backlog is trimmed
   */
  private static readonly trimAfter: number = 1024

  /**
   * What each thread runs
   */
  private readonly script: string | URL

  /**
   * Each thread, or null
   */
  private readonly workers: (RuntimeThread | null)[]

  /**
   * Backoff for threads that keep dying
   */
  private readonly policy: RestartPolicy

  /**
   * Milliseconds a thread gets per job, or zero
   */
  private readonly jobTimeout: number

  /**
   * Jobs allowed in flight per worker at once
   */
  private readonly maxPerWorker: number

  /**
   * Threads currently waiting out restart backoff
   */
  private pendingRestarts: number

  /**
   * Jobs in flight per worker
   */
  private readonly load: number[]

  /**
   * Jobs waiting for a reply, by id
   */
  private readonly jobs: Map<number, Job<O>>

  /**
   * Jobs waiting for a thread, oldest first from head
   */
  private backlog: Queued<I, O>[]

  /**
   * Where the oldest waiting job sits in backlog
   */
  private head: number

  /**
   * Settles for callers waiting on space, or null
   */
  private roomy: PromiseWithResolvers<undefined> | null

  /**
   * Cap on jobs held
   */
  private readonly maxQueued: number

  /**
   * Next job id
   */
  private nextId: number

  /**
   * Whether close was called
   */
  private closed: boolean

  /**
   * Jobs that succeeded
   */
  private completed: number

  /**
   * Jobs that failed
   */
  private failed: number

  /**
   * Threads replaced after a crash
   */
  private restarts: number

  /**
   * Starts the threads straight away
   * @param options script, size and limits
   */
  public constructor(options: WorkerPoolOptions) {
    const count = options.workers ?? navigator.hardwareConcurrency
    const reason = WorkerPool.refusal(count, options)
    if (reason !== null) throw new RangeError(reason)

    this.jobTimeout = options.jobTimeout ?? 0
    this.maxPerWorker = this.jobTimeout > 0 ? 1 : WorkerPool.pipelined
    this.pendingRestarts = 0
    this.maxQueued = options.maxQueued ?? WorkerPool.defaultMaxQueued
    this.jobs = new Map<number, Job<O>>()
    this.backlog = []
    this.head = 0
    this.roomy = null
    this.nextId = 1
    this.closed = false
    this.completed = 0
    this.failed = 0
    this.restarts = 0
    this.script = options.script
    this.load = Array.from({ length: count }, (): number => 0)
    this.policy = new RestartPolicy(count, false)
    this.workers = Array.from(
      { length: count },
      (_: unknown, index: number): RuntimeThread => this.spawn(index),
    )
  }

  /**
   * Why the options are bad, or null
   * @param count threads asked for
   * @param options pool settings
   */
  private static refusal(
    count: number,
    options: WorkerPoolOptions,
  ): string | null {
    if (!Number.isInteger(count) || count < 1) return 'Worker count is invalid'

    const timeout = options.jobTimeout
    if (timeout !== undefined && (!Number.isFinite(timeout) || timeout < 0)) {
      return 'Timeout is invalid'
    }

    return null
  }

  /**
   * Jobs held right now, running or waiting
   */
  public get size(): number {
    return this.jobs.size + this.backlog.length - this.head
  }

  /**
   * Whether the next job would be refused
   */
  public get isFull(): boolean {
    return this.size >= this.maxQueued
  }

  /**
   * Resolves once the pool can take another job
   */
  public room(): Promise<void> {
    if (this.closed || !this.isFull) return Promise.resolve()

    this.roomy ??= Promise.withResolvers<undefined>()
    return this.roomy.promise
  }

  /**
   * Counts since the pool started
   */
  public get stats(): WorkerPoolStats {
    return {
      running: this.jobs.size,
      queued: this.backlog.length - this.head,
      completed: this.completed,
      failed: this.failed,
      restarts: this.restarts,
    }
  }

  /**
   * Runs a job on the first thread with time for it
   * @param input structured-cloneable job input
   * @param transfer buffers to move rather than copy
   */
  public run(input: I, transfer: readonly Transferable[] = []): Promise<O> {
    if (this.closed) return Promise.reject(new Error('Pool is closed'))
    if (this.isFull) return Promise.reject(new Error('Pool is full'))

    const worker = this.leastBusy()
    if (worker < 0 && this.pendingRestarts === 0) {
      return Promise.reject(new Error('Pool has no workers'))
    }

    const queued: Queued<I, O> = {
      request: { id: this.nextId++, input },
      transfer,
      result: Promise.withResolvers<O>(),
    }
    if (worker >= 0 && (this.load[worker] ?? 0) < this.maxPerWorker) {
      this.post(worker, queued)
    } else {
      this.backlog.push(queued)
    }

    return queued.result.promise
  }

  /**
   * Stops every thread and fails what's still in flight
   */
  public close(): Promise<void> {
    this.closed = true
    this.pendingRestarts = 0

    this.policy.cancel()
    const terminations: Promise<void>[] = []
    for (const worker of this.workers) {
      if (worker === null) continue
      const closing = worker.terminate()
      if (closing !== undefined) terminations.push(closing)
    }

    for (const job of this.jobs.values()) {
      if (job.timer !== null) clearTimeout(job.timer)
      job.result.reject(new Error('Pool is closed'))
    }

    for (let index = this.head; index < this.backlog.length; index++) {
      this.backlog[index]?.result.reject(new Error('Pool is closed'))
    }

    this.jobs.clear()
    this.backlog = []
    this.head = 0
    this.release()
    return terminations.length === 0
      ? Promise.resolve()
      : Promise.all(terminations).then((): void => undefined)
  }

  /**
   * Starts one thread and wires up its replies
   * @param index its slot in the pool
   */
  private spawn(index: number): RuntimeThread {
    const worker = Runtime.current.spawnThread({
      /**
       * Entry file to run
       */
      script: WorkerPool.scriptPath(this.script),
    })

    worker.onMessage((data: unknown): void => {
      this.settle(data as WorkerReply<O>)
    })
    worker.onError((cause: unknown): void => {
      this.replace(index, worker, new Error('Worker failed', { cause }))
    })
    worker.onClose((): void => {
      this.replace(index, worker, new Error('Worker failed'))
    })
    return worker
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
   * Swaps a dead thread for a new one
   * @param index the thread's slot
   * @param worker the thread that died
   * @param error why it failed
   */
  private replace(index: number, worker: RuntimeThread, error: Error): void {
    if (this.closed || this.workers[index] !== worker) return
    this.workers[index] = null
    void worker.terminate()
    this.fail(index, error)
    this.restarts += 1
    this.pendingRestarts += 1

    this.policy.restart(index, false, (): void => {
      if (this.closed) return

      this.pendingRestarts -= 1
      this.workers[index] = this.spawn(index)
      this.feed(index)
    })
  }

  /**
   * Resolves or rejects the job a reply belongs to
   * @param reply what the worker sent
   */
  private settle(reply: WorkerReply<O>): void {
    const job = this.jobs.get(reply.id)
    if (job === undefined) return

    if (job.timer !== null) clearTimeout(job.timer)
    this.jobs.delete(reply.id)
    this.load[job.worker] = (this.load[job.worker] ?? 1) - 1
    this.policy.settle(job.worker)
    this.feed(job.worker)
    this.release()

    if (reply.error !== undefined) {
      this.failed += 1
      job.result.reject(new Error(reply.error))
      return
    }

    this.completed += 1
    job.result.resolve(reply.output as O)
  }

  /**
   * Fails every job a dead thread had
   * @param index the thread's slot
   * @param error why it failed
   */
  private fail(index: number, error: Error): void {
    for (const [id, job] of this.jobs) {
      if (job.worker !== index) continue

      if (job.timer !== null) clearTimeout(job.timer)
      this.jobs.delete(id)
      this.failed += 1
      job.result.reject(error)
    }

    this.load[index] = 0
    this.release()
  }

  /**
   * Sends a job to a thread, false if its input can't be cloned
   * @param worker which thread
   * @param queued the job
   */
  private post(worker: number, queued: Queued<I, O>): boolean {
    const thread = this.workers[worker] ?? null
    if (thread === null) return false

    try {
      if (queued.transfer.length === 0) thread.postMessage(queued.request)
      else thread.postMessage(queued.request, queued.transfer)
    } catch (cause) {
      queued.result.reject(new Error('Input is invalid', { cause }))
      return false
    }

    const timer = this.jobTimeout > 0 ? this.watch(worker, thread) : null
    this.jobs.set(queued.request.id, { result: queued.result, worker, timer })
    this.load[worker] = (this.load[worker] ?? 0) + 1
    return true
  }

  /**
   * Tops a thread up from the waiting jobs
   * @param worker which thread
   */
  private feed(worker: number): void {
    if (this.workers[worker] === null) return

    let dropped = false
    while ((this.load[worker] ?? 0) < this.maxPerWorker) {
      const queued = this.backlog[this.head]
      if (queued === undefined) break

      this.head += 1
      if (!this.post(worker, queued)) {
        this.failed += 1
        dropped = true
      }
    }

    this.trim()
    if (dropped) this.release()
  }

  /**
   * Drops the backlog slots already handed out
   */
  private trim(): void {
    if (this.head === this.backlog.length) {
      this.backlog = []
      this.head = 0
      return
    }

    if (this.head < WorkerPool.trimAfter) return
    if (this.head * 2 < this.backlog.length) return

    this.backlog = this.backlog.slice(this.head)
    this.head = 0
  }

  /**
   * Replaces a thread that sits on a job too long
   * @param worker which slot
   * @param thread the thread handed the job
   */
  private watch(worker: number, thread: RuntimeThread): RuntimeTimeout {
    const timer = setTimeout((): void => {
      this.replace(worker, thread, new Error('Job timed out'))
    }, this.jobTimeout)
    timer.unref()
    return timer
  }

  /**
   * Wakes callers waiting on space
   */
  private release(): void {
    const roomy = this.roomy
    if (roomy === null || (!this.closed && this.isFull)) return

    this.roomy = null
    roomy.resolve(undefined)
  }

  /**
   * Slot of the live thread with the fewest jobs, or -1
   */
  private leastBusy(): number {
    let best = -1

    for (let index = 0; index < this.load.length; index++) {
      if (this.workers[index] === null) continue
      if (best < 0 || (this.load[index] ?? 0) < (this.load[best] ?? 0)) {
        best = index
      }
    }

    return best
  }
}
