import { adopt, pending, resolved } from '../resolved/index.ts'

/**
 * Lets the owner react when work starts piling up and when it clears
 */
export type QueueEvents = {
  /**
   * Fires the first time something has to wait its turn
   */
  readonly onBusy: () => void

  /**
   * Fires once the backlog is empty again after onBusy
   */
  readonly onIdle: () => void
}

/**
 * Something stuck in the backlog waiting its turn
 */
type Job = {
  /**
   * Function to call when it's this job's turn
   */
  readonly task: (value: unknown) => void | Promise<void>

  /**
   * Argument for the task, saves allocating a closure
   */
  readonly value: unknown

  /**
   * Settled when the task finishes, handed back to whoever queued it
   */
  readonly result: PromiseWithResolvers<undefined>
}

/**
 * Serial task runner that skips the queue entirely when nothing's running
 * @class
 */
export class EventQueue {
  /**
   * Owner's busy and idle hooks, the channel uses them for backpressure
   */
  private readonly events: QueueEvents

  /**
   * Jobs waiting behind the current one, oldest first
   */
  private readonly backlog: Job[]

  /**
   * True while a task is in progress
   */
  private running: boolean

  /**
   * Set once onBusy has fired, so onIdle only fires after it
   */
  private busy: boolean

  /**
   * Starts empty and idle
   * @param events told when we back up and when we clear
   */
  public constructor(events: QueueEvents) {
    this.events = events
    this.backlog = []
    this.running = false
    this.busy = false
  }

  /**
   * Tasks waiting plus the one running, if any
   */
  public get size(): number {
    return this.backlog.length + (this.running ? 1 : 0)
  }

  /**
   * Runs synchronously if we're idle, otherwise queues it
   * @param task work to do in order
   */
  public run(task: () => void | Promise<void>): Promise<void> {
    return this.runWith(task, undefined)
  }

  /**
   * Same as run but passes value through, so callers can avoid a closure
   * @param task work to do in order
   * @param value handed to the task when it runs
   */
  public runWith<T>(
    task: (value: T) => void | Promise<void>,
    value: T,
  ): Promise<void> {
    if (this.running) {
      return this.defer(task as (value: unknown) => void | Promise<void>, value)
    }

    this.running = true

    let result: void | Promise<void>
    try {
      result = task(value)
    } catch (error) {
      this.drain()
      return Promise.reject(
        error instanceof Error
          ? error
          : new Error('Task failed', { cause: error }),
      )
    }

    if (result === undefined || result === resolved) {
      if (this.backlog.length === 0 && !this.busy) this.running = false
      else this.drain()
      return resolved
    }

    const waiting = result instanceof Promise ? result : adopt(result)
    return waiting.finally((): void => {
      this.drain()
    })
  }

  /**
   * Null if done synchronously, the error if it threw, otherwise its promise
   * @param task what to call
   * @param value its argument
   */
  private static invoke<T>(
    task: (value: T) => void | Promise<void>,
    value: T,
  ): Promise<void> | Error | null {
    let result: void | Promise<void>
    try {
      result = task(value)
    } catch (error) {
      return error instanceof Error
        ? error
        : new Error('Task failed', { cause: error })
    }

    return pending(result)
  }

  /**
   * Adds to the backlog and fires onBusy if this is the first one waiting
   * @param task what to call later
   * @param value its argument
   */
  private defer(
    task: (value: unknown) => void | Promise<void>,
    value: unknown,
  ): Promise<void> {
    const job: Job = { task, value, result: Promise.withResolvers<undefined>() }

    this.backlog.push(job)
    if (!this.busy) {
      this.busy = true
      this.events.onBusy()
    }

    return job.result.promise
  }

  /**
   * Works through the backlog synchronously, picking back up after any async job
   */
  private drain(): void {
    for (let job = this.backlog.shift(); job !== undefined;) {
      const current = job
      const outcome = EventQueue.invoke(current.task, current.value)

      if (outcome === null) {
        current.result.resolve(undefined)
      } else if (outcome instanceof Error) {
        current.result.reject(outcome)
      } else {
        outcome.then(
          (): void => {
            current.result.resolve(undefined)
            this.drain()
          },
          (error: unknown): void => {
            current.result.reject(error)
            this.drain()
          },
        )
        return
      }

      job = this.backlog.shift()
    }

    this.running = false
    if (this.busy) {
      this.busy = false
      this.events.onIdle()
    }
  }
}
